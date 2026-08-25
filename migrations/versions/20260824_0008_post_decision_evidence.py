"""增加实时评估截止时间与可恢复的事后证据 outbox。

Revision ID: 20260824_0008
Revises: 20260824_0007
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "20260824_0008"
down_revision: str | None = "20260824_0007"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """回填固定 25 分钟评估期限，并安装 Outcome/Feedback 证据恢复队列。"""
    op.add_column(
        "signals",
        sa.Column("evaluation_due_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.execute(
        "UPDATE signals SET evaluation_due_at = window_end + INTERVAL '25 minutes'"
    )
    op.alter_column("signals", "evaluation_due_at", nullable=False)
    op.create_check_constraint(
        "ck_signals_evaluation_due_at",
        "signals",
        "evaluation_due_at >= window_end",
    )
    op.create_index(
        "ix_signals_due_evaluation",
        "signals",
        ["evaluation_due_at", "status"],
        postgresql_where=sa.text("status != 'EVALUATED'"),
    )

    op.create_table(
        "post_decision_evidence_outbox",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("signal_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("aggregate_kind", sa.String(length=32), nullable=False),
        sa.Column("aggregate_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("status", sa.String(length=16), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("evidence_ref", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("lease_owner", sa.String(length=64), nullable=True),
        sa.Column("lease_epoch", sa.BigInteger(), server_default="0", nullable=False),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_error_type", sa.String(length=255), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "aggregate_kind IN ('OUTCOME', 'USER_FEEDBACK')",
            name="ck_post_decision_outbox_kind",
        ),
        sa.CheckConstraint(
            "status IN ('PENDING', 'RECORDED')",
            name="ck_post_decision_outbox_status",
        ),
        sa.CheckConstraint(
            "lease_epoch >= 0",
            name="ck_post_decision_outbox_lease_epoch",
        ),
        sa.CheckConstraint(
            "(lease_owner IS NULL) = (lease_expires_at IS NULL)",
            name="ck_post_decision_outbox_lease_pair",
        ),
        sa.ForeignKeyConstraint(
            ["signal_id"], ["signals.id"], ondelete="CASCADE"
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "aggregate_kind",
            "aggregate_id",
            name="uq_post_decision_outbox_aggregate",
        ),
    )
    op.create_index(
        "ix_post_decision_outbox_pending",
        "post_decision_evidence_outbox",
        ["status", "created_at", "id"],
        postgresql_where=sa.text("status = 'PENDING'"),
    )


def downgrade() -> None:
    """移除事后证据队列与实时评估期限。"""
    op.drop_index(
        "ix_post_decision_outbox_pending",
        table_name="post_decision_evidence_outbox",
    )
    op.drop_table("post_decision_evidence_outbox")
    op.drop_index("ix_signals_due_evaluation", table_name="signals")
    op.drop_constraint("ck_signals_evaluation_due_at", "signals", type_="check")
    op.drop_column("signals", "evaluation_due_at")
