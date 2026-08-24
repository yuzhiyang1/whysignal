"""为通知 attempt 增加不确定态与有限重试队列。

Revision ID: 20260824_0007
Revises: 20260824_0006
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "20260824_0007"
down_revision: str | None = "20260824_0006"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """保存 attempt 次数、下次时间，并让可能已送达的记录停止自动重放。"""
    op.drop_constraint("ck_notifications_status", "notification_attempts", type_="check")
    op.add_column(
        "notification_attempts",
        sa.Column("attempt_count", sa.Integer(), server_default="1", nullable=False),
    )
    op.add_column(
        "notification_attempts",
        sa.Column("next_attempt_at", sa.DateTime(timezone=True), nullable=True),
    )
    # 升级时遗留 PENDING 无法证明是否已越过 HTTP 边界，必须保守停止重试。
    op.execute("UPDATE notification_attempts SET status = 'UNKNOWN' WHERE status = 'PENDING'")
    op.execute(
        "WITH ranked AS ("
        " SELECT id, row_number() OVER "
        "(PARTITION BY signal_id, channel ORDER BY created_at, id) AS n"
        " FROM notification_attempts"
        ") UPDATE notification_attempts AS attempts SET attempt_count = ranked.n"
        " FROM ranked WHERE attempts.id = ranked.id"
    )
    op.execute(
        "UPDATE notification_attempts SET next_attempt_at = created_at"
        " WHERE status = 'FAILED' AND response_snapshot->>'retryable' = 'true'"
    )
    op.create_check_constraint(
        "ck_notifications_status",
        "notification_attempts",
        "status IN ('PENDING', 'SUCCEEDED', 'FAILED', 'UNKNOWN')",
    )
    op.create_check_constraint(
        "ck_notifications_attempt_count",
        "notification_attempts",
        "attempt_count >= 1",
    )
    op.create_index(
        "ix_notification_due_failed",
        "notification_attempts",
        ["next_attempt_at", "signal_id"],
        unique=False,
        postgresql_where=sa.text("status = 'FAILED' AND next_attempt_at IS NOT NULL"),
    )
    op.create_index(
        "uq_notification_delivery_barrier",
        "notification_attempts",
        ["signal_id", "channel"],
        unique=True,
        postgresql_where=sa.text("status IN ('PENDING', 'SUCCEEDED', 'UNKNOWN')"),
    )


def downgrade() -> None:
    """移除重试扩展；UNKNOWN 只能降级成不可调度的 FAILED 审计记录。"""
    op.drop_index("uq_notification_delivery_barrier", table_name="notification_attempts")
    op.drop_index("ix_notification_due_failed", table_name="notification_attempts")
    op.drop_constraint(
        "ck_notifications_attempt_count", "notification_attempts", type_="check"
    )
    op.drop_constraint("ck_notifications_status", "notification_attempts", type_="check")
    op.execute(
        "UPDATE notification_attempts SET status = 'FAILED',"
        " error_message = COALESCE(error_message, 'UNKNOWN_DELIVERY_STATE')"
        " WHERE status = 'UNKNOWN'"
    )
    op.create_check_constraint(
        "ck_notifications_status",
        "notification_attempts",
        "status IN ('PENDING', 'SUCCEEDED', 'FAILED')",
    )
    op.drop_column("notification_attempts", "next_attempt_at")
    op.drop_column("notification_attempts", "attempt_count")
