"""建立 WhySignal v0.1 的领域持久化表。

Revision ID: 20260824_0001
Revises: None
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "20260824_0001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_CREATED_AT = sa.Column(
    "created_at",
    sa.DateTime(timezone=True),
    server_default=sa.text("CURRENT_TIMESTAMP"),
    nullable=False,
)
_UPDATED_AT = sa.Column(
    "updated_at",
    sa.DateTime(timezone=True),
    server_default=sa.text("CURRENT_TIMESTAMP"),
    nullable=False,
)


def upgrade() -> None:
    """创建七张业务表以及幂等、状态和范围约束。"""
    op.create_table(
        "market_observations",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("source", sa.String(length=64), nullable=False),
        sa.Column("instrument", sa.String(length=32), nullable=False),
        sa.Column("observed_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("kind", sa.String(length=64), nullable=False),
        sa.Column("numeric_value", sa.Float(), nullable=True),
        sa.Column("unit", sa.String(length=32), nullable=True),
        sa.Column("snapshot", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        _CREATED_AT.copy(),
        sa.CheckConstraint(
            "instrument = 'BTC-USDT-SWAP'",
            name="ck_market_observations_supported_instrument",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "source",
            "instrument",
            "observed_at",
            "kind",
            name="uq_market_observation_source_instrument_time_kind",
        ),
    )
    op.create_table(
        "derived_features",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("instrument", sa.String(length=32), nullable=False),
        sa.Column("feature_type", sa.String(length=64), nullable=False),
        sa.Column("formula_version", sa.String(length=128), nullable=False),
        sa.Column("window_start", sa.DateTime(timezone=True), nullable=False),
        sa.Column("window_end", sa.DateTime(timezone=True), nullable=False),
        sa.Column("numeric_value", sa.Float(), nullable=False),
        sa.Column("unit", sa.String(length=32), nullable=True),
        sa.Column("input_hash", sa.String(length=64), nullable=False),
        sa.Column("snapshot", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        _CREATED_AT.copy(),
        sa.CheckConstraint(
            "instrument = 'BTC-USDT-SWAP'",
            name="ck_derived_features_supported_instrument",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "instrument",
            "feature_type",
            "formula_version",
            "window_start",
            name="uq_derived_feature_formula_window",
        ),
    )
    op.create_table(
        "signals",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("idempotency_key", sa.String(length=64), nullable=False),
        sa.Column("instrument", sa.String(length=32), nullable=False),
        sa.Column("rule_version", sa.String(length=128), nullable=False),
        sa.Column("window_start", sa.DateTime(timezone=True), nullable=False),
        sa.Column("window_end", sa.DateTime(timezone=True), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("summary", sa.String(length=500), nullable=False),
        sa.Column("score", sa.Float(), nullable=False),
        sa.Column("snapshot", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        _CREATED_AT.copy(),
        _UPDATED_AT.copy(),
        sa.CheckConstraint(
            "instrument = 'BTC-USDT-SWAP'", name="ck_signals_supported_instrument"
        ),
        sa.CheckConstraint("score >= 0 AND score <= 1", name="ck_signals_score"),
        sa.CheckConstraint(
            "status IN ('CANDIDATE', 'INVESTIGATING', 'NOTIFIED', "
            "'SUPPRESSED', 'INCONCLUSIVE', 'EVALUATED')",
            name="ck_signals_status",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("idempotency_key", name="uq_signals_idempotency_key"),
        sa.UniqueConstraint(
            "instrument",
            "rule_version",
            "window_start",
            name="uq_signals_instrument_rule_window",
        ),
    )
    op.create_table(
        "evidence_refs",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("signal_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("entity_id", sa.String(length=255), nullable=False),
        sa.Column("evidence_kind", sa.String(length=64), nullable=False),
        sa.Column("occurred_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("content_hash", sa.String(length=64), nullable=False),
        _CREATED_AT.copy(),
        sa.ForeignKeyConstraint(["signal_id"], ["signals.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("signal_id", "entity_id", name="uq_evidence_ref_signal_entity"),
    )
    op.create_table(
        "notification_attempts",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("signal_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("channel", sa.String(length=16), nullable=False),
        sa.Column("status", sa.String(length=16), nullable=False),
        sa.Column("idempotency_key", sa.String(length=64), nullable=False),
        sa.Column("provider_message_id", sa.String(length=255), nullable=True),
        sa.Column("delivered_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("error_message", sa.String(length=1000), nullable=True),
        sa.Column("response_snapshot", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        _CREATED_AT.copy(),
        _UPDATED_AT.copy(),
        sa.CheckConstraint("channel IN ('WEB', 'FEISHU')", name="ck_notifications_channel"),
        sa.CheckConstraint(
            "status IN ('PENDING', 'SUCCEEDED', 'FAILED')",
            name="ck_notifications_status",
        ),
        sa.ForeignKeyConstraint(["signal_id"], ["signals.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("idempotency_key", name="uq_notification_idempotency_key"),
    )
    op.create_index(
        "uq_notification_success_per_channel",
        "notification_attempts",
        ["signal_id", "channel"],
        unique=True,
        postgresql_where=sa.text("status = 'SUCCEEDED'"),
    )
    op.create_table(
        "user_feedback",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("signal_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("feedback_type", sa.String(length=64), nullable=False),
        sa.Column("comment", sa.String(length=1000), nullable=True),
        sa.Column("snapshot", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        _CREATED_AT.copy(),
        _UPDATED_AT.copy(),
        sa.ForeignKeyConstraint(["signal_id"], ["signals.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("signal_id", "feedback_type", name="uq_feedback_signal_type"),
    )
    op.create_table(
        "signal_outcomes",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("signal_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("evaluated_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("evaluation_window_end", sa.DateTime(timezone=True), nullable=False),
        sa.Column("direction", sa.String(length=16), nullable=False),
        sa.Column("realized_return_pct", sa.Float(), nullable=False),
        sa.Column("max_abs_move_pct", sa.Float(), nullable=False),
        sa.Column("snapshot", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        _CREATED_AT.copy(),
        _UPDATED_AT.copy(),
        sa.CheckConstraint(
            "direction IN ('UP', 'DOWN', 'FLAT')",
            name="ck_signal_outcomes_direction",
        ),
        sa.ForeignKeyConstraint(["signal_id"], ["signals.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("signal_id", name="uq_signal_outcomes_signal_id"),
    )


def downgrade() -> None:
    """按依赖逆序删除 WhySignal v0.1 表。"""
    op.drop_table("signal_outcomes")
    op.drop_table("user_feedback")
    op.drop_index("uq_notification_success_per_channel", table_name="notification_attempts")
    op.drop_table("notification_attempts")
    op.drop_table("evidence_refs")
    op.drop_table("signals")
    op.drop_table("derived_features")
    op.drop_table("market_observations")
