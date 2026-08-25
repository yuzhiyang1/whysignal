"""新增可租约恢复的调查 attempt 与决策 outbox。

Revision ID: 20260824_0005
Revises: 20260824_0004
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "20260824_0005"
down_revision: str | None = "20260824_0004"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """保存不可变模型请求、阶段、租约和稳定 AgentDecision outbox。"""
    op.create_table(
        "investigation_attempts",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("signal_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("attempt_key", sa.String(length=64), nullable=False),
        sa.Column("phase", sa.String(length=32), nullable=False),
        sa.Column("request_snapshot", postgresql.JSONB(), nullable=False),
        sa.Column("evidence_plan", postgresql.JSONB(), nullable=False),
        sa.Column("validated_result", postgresql.JSONB(), nullable=True),
        sa.Column("decision_payload", postgresql.JSONB(), nullable=True),
        sa.Column("decision_ref", postgresql.JSONB(), nullable=True),
        sa.Column("lease_owner", sa.String(length=64), nullable=True),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_error_type", sa.String(length=255), nullable=True),
        sa.Column("model_completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("semantica_completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("finalized_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("CURRENT_TIMESTAMP"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("CURRENT_TIMESTAMP"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "phase IN ('PREPARED', 'EVIDENCE_READY', 'MODEL_COMPLETED', "
            "'DECISION_RECORDED', 'FINALIZED')",
            name="ck_investigation_attempts_phase",
        ),
        sa.CheckConstraint(
            "(lease_owner IS NULL) = (lease_expires_at IS NULL)",
            name="ck_investigation_attempts_lease_pair",
        ),
        sa.ForeignKeyConstraint(["signal_id"], ["signals.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("attempt_key", name="uq_investigation_attempts_attempt_key"),
        sa.UniqueConstraint("signal_id", name="uq_investigation_attempts_signal_id"),
    )


def downgrade() -> None:
    """删除调查 Saga；信号、观察和已有 evidence ref 保持不变。"""
    op.drop_table("investigation_attempts")
