"""规范旧 0002 中无 endpoint 的采集 gap。

Revision ID: 20260824_0003
Revises: 20260824_0002
"""

from collections.abc import Sequence
from datetime import datetime
from hashlib import sha256

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "20260824_0003"
down_revision: str | None = "20260824_0002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_GAP_ENDPOINT_NOT_APPLICABLE = "NOT_APPLICABLE"


def upgrade() -> None:
    """把旧无 endpoint gap 规范化，并改用 0003 发布时的当前稳定键。"""
    observations = sa.table(
        "market_observations",
        sa.column("id", postgresql.UUID(as_uuid=True)),
        sa.column("source", sa.String()),
        sa.column("instrument", sa.String()),
        sa.column("observed_at", sa.DateTime(timezone=True)),
        sa.column("kind", sa.String()),
        sa.column("snapshot", postgresql.JSONB()),
        sa.column("idempotency_key", sa.String()),
    )
    connection = op.get_bind()
    rows = connection.execute(
        sa.select(
            observations.c.id,
            observations.c.source,
            observations.c.instrument,
            observations.c.observed_at,
            observations.c.kind,
            observations.c.snapshot,
            observations.c.idempotency_key,
        )
    ).mappings().all()
    pending_updates: list[tuple[object, str, dict[str, object]]] = []
    prospective_key_owners: dict[str, object] = {}
    for row in rows:
        snapshot_value = row["snapshot"]
        snapshot = dict(snapshot_value) if isinstance(snapshot_value, dict) else {}
        if row["kind"] != "COLLECTION_GAP":
            target_key = row["idempotency_key"]
        else:
            endpoint = snapshot.get("endpoint")
            if isinstance(endpoint, str) and endpoint.strip():
                target_key = row["idempotency_key"]
            elif endpoint is not None and not isinstance(endpoint, str):
                raise RuntimeError(
                    "0003 无法安全规范非字符串 endpoint；"
                    f"market_observations.id={row['id']}, type={type(endpoint).__name__}"
                )
            else:
                snapshot["endpoint"] = _GAP_ENDPOINT_NOT_APPLICABLE
                target_key = _build_v0003_market_observation_key(
                    source=row["source"],
                    instrument=row["instrument"],
                    observed_at=row["observed_at"],
                    kind=row["kind"],
                    snapshot=snapshot,
                )
                pending_updates.append((row["id"], target_key, snapshot))

        conflicting_id = prospective_key_owners.get(target_key)
        if conflicting_id is not None:
            raise RuntimeError(
                "0003 market observation idempotency conflict: "
                f"key={target_key}, ids={conflicting_id},{row['id']}; "
                "resolve the duplicate business rows before retrying"
            )
        prospective_key_owners[target_key] = row["id"]

    # 全部 prospective key 校验通过后再更新，避免冲突处置前留下部分改写。
    for observation_id, idempotency_key, snapshot in pending_updates:
        connection.execute(
            observations.update()
            .where(observations.c.id == observation_id)
            .values(idempotency_key=idempotency_key, snapshot=snapshot)
        )


def downgrade() -> None:
    """拒绝有损逆转，因为无法区分原始缺字段、NULL 与空白字符串。"""
    raise RuntimeError("0003 endpoint 数据规范化不可无损降级；请从升级前备份恢复")


def _build_v0003_market_observation_key(
    *,
    source: str,
    instrument: str,
    observed_at: datetime,
    kind: str,
    snapshot: dict[str, object],
) -> str:
    """冻结 0003 发布时的当前算法，避免将来运行时 helper 再次改变迁移结果。"""
    parts = [source, instrument, observed_at.isoformat(), kind]
    if kind == "COLLECTION_GAP":
        category = snapshot.get("category")
        endpoint = snapshot.get("endpoint")
        if not isinstance(category, str) or not category.strip():
            category = "__legacy_missing_category__"
        if not isinstance(endpoint, str) or not endpoint.strip():
            endpoint = _GAP_ENDPOINT_NOT_APPLICABLE
        parts.extend((category, endpoint))
    return sha256("|".join(parts).encode("utf-8")).hexdigest()
