"""为调查 Saga 增加 fencing token 与 durable Context 阶段。

Revision ID: 20260824_0006
Revises: 20260824_0005
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "20260824_0006"
down_revision: str | None = "20260824_0005"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """加入单调 epoch、上下文快照，并把 CONTEXT_READY 纳入 phase 约束。"""
    op.drop_constraint(
        "ck_investigation_attempts_phase",
        "investigation_attempts",
        type_="check",
    )
    op.add_column(
        "investigation_attempts",
        sa.Column(
            "lease_epoch",
            sa.BigInteger(),
            server_default=sa.text("0"),
            nullable=False,
        ),
    )
    op.add_column(
        "investigation_attempts",
        sa.Column("context_snapshot", postgresql.JSONB(), nullable=True),
    )
    op.add_column(
        "investigation_attempts",
        sa.Column("model_request_snapshot", postgresql.JSONB(), nullable=True),
    )
    # 0005 的 PREPARED 已经在建 attempt 前读取并固化 Context；升级时把旧完整
    # evidence_plan/request 视为已提交 context 快照，避免恢复后重复调用来源。
    op.execute(
        "UPDATE investigation_attempts SET "
        "context_snapshot = jsonb_build_object("
        "'version', 1, 'entries', jsonb_build_array()), "
        "model_request_snapshot = request_snapshot, "
        "phase = CASE WHEN phase = 'PREPARED' THEN 'CONTEXT_READY' ELSE phase END"
    )
    op.create_check_constraint(
        "ck_investigation_attempts_phase",
        "investigation_attempts",
        "phase IN ('PREPARED', 'CONTEXT_READY', 'EVIDENCE_READY', "
        "'MODEL_COMPLETED', 'DECISION_RECORDED', 'FINALIZED')",
    )
    op.create_check_constraint(
        "ck_investigation_attempts_lease_epoch",
        "investigation_attempts",
        "lease_epoch >= 0",
    )


def downgrade() -> None:
    """移除 fencing/context 扩展并恢复 0005 phase 约束。"""
    op.drop_constraint(
        "ck_investigation_attempts_lease_epoch",
        "investigation_attempts",
        type_="check",
    )
    op.drop_constraint(
        "ck_investigation_attempts_phase",
        "investigation_attempts",
        type_="check",
    )
    op.execute(
        "UPDATE investigation_attempts SET phase = 'PREPARED' "
        "WHERE phase = 'CONTEXT_READY'"
    )
    op.create_check_constraint(
        "ck_investigation_attempts_phase",
        "investigation_attempts",
        "phase IN ('PREPARED', 'EVIDENCE_READY', 'MODEL_COMPLETED', "
        "'DECISION_RECORDED', 'FINALIZED')",
    )
    op.drop_column("investigation_attempts", "model_request_snapshot")
    op.drop_column("investigation_attempts", "context_snapshot")
    op.drop_column("investigation_attempts", "lease_epoch")
