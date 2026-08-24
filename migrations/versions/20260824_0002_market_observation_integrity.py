"""升级市场 observation 的精度与 gap 幂等边界。

Revision ID: 20260824_0002
Revises: 20260824_0001
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

from whysignal.persistence.market_observation_keys import build_market_observation_key

revision: str = "20260824_0002"
down_revision: str | None = "20260824_0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """回填稳定键、保留历史数据，并将行情数值从 Float 升级为 NUMERIC。"""
    op.add_column(
        "market_observations",
        sa.Column("idempotency_key", sa.String(length=64), nullable=True),
    )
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
        )
    ).mappings()
    for row in rows:
        snapshot_value = row["snapshot"]
        snapshot = dict(snapshot_value) if isinstance(snapshot_value, dict) else {}
        details = build_market_observation_key(
            source=row["source"],
            instrument=row["instrument"],
            observed_at=row["observed_at"],
            kind=row["kind"],
            snapshot=snapshot,
        )
        if details.missing_gap_fields:
            snapshot["migration_compatibility"] = {
                "market_observation_idempotency": "legacy_missing_"
                + "_and_".join(details.missing_gap_fields),
            }
        connection.execute(
            observations.update()
            .where(observations.c.id == row["id"])
            .values(idempotency_key=details.key, snapshot=snapshot)
        )
    op.alter_column("market_observations", "idempotency_key", nullable=False)
    op.create_unique_constraint(
        "uq_market_observation_idempotency_key",
        "market_observations",
        ["idempotency_key"],
    )
    op.drop_constraint(
        "uq_market_observation_source_instrument_time_kind",
        "market_observations",
        type_="unique",
    )
    op.alter_column(
        "market_observations",
        "numeric_value",
        existing_type=sa.Float(),
        type_=sa.Numeric(asdecimal=True),
        postgresql_using="numeric_value::numeric",
    )


def downgrade() -> None:
    """安全撤销 key 结构；NUMERIC 保留，避免伪装成无损 Float 精度恢复。"""
    connection = op.get_bind()
    duplicates = connection.execute(
        sa.text(
            "SELECT 1 FROM market_observations "
            "GROUP BY source, instrument, observed_at, kind HAVING COUNT(*) > 1 LIMIT 1"
        )
    ).first()
    if duplicates is not None:
        raise RuntimeError(
            "存在同周期不同 gap，无法安全恢复 0001 的旧复合唯一约束；请先完成数据处置"
        )
    op.drop_constraint(
        "uq_market_observation_idempotency_key",
        "market_observations",
        type_="unique",
    )
    op.create_unique_constraint(
        "uq_market_observation_source_instrument_time_kind",
        "market_observations",
        ["source", "instrument", "observed_at", "kind"],
    )
    op.drop_column("market_observations", "idempotency_key")
    # NUMERIC -> Float 会损失已保存精度，故降级只逆转可无损恢复的 key 结构。
