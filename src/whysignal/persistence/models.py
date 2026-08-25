"""WhySignal 的 PostgreSQL 关系模型。"""

from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any, cast
from uuid import UUID, uuid4

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Numeric,
    String,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import UUID as PostgreSQLUUID
from sqlalchemy.orm import Mapped, mapped_column

from whysignal.persistence.base import Base
from whysignal.signals.models import InvestigationPhase, NotificationChannel, SignalStatus


def _evaluation_due_default(context: Any) -> datetime:
    """让 ORM/Core 新信号默认采用 v0.1 固定的 25 分钟评估窗口。"""
    parameters = context.get_current_parameters()
    return cast(datetime, parameters["window_end"]) + timedelta(minutes=25)


class MarketObservationRecord(Base):
    """来自公共行情源的一条规范化市场观察。"""

    __tablename__ = "market_observations"
    __table_args__ = (
        UniqueConstraint("idempotency_key", name="uq_market_observation_idempotency_key"),
        Index(
            "ix_market_observations_instrument_collection_slot",
            "instrument",
            "collection_slot_at",
        ),
        CheckConstraint(
            "instrument = 'BTC-USDT-SWAP'",
            name="ck_market_observations_supported_instrument",
        ),
    )

    id: Mapped[UUID] = mapped_column(
        PostgreSQLUUID(as_uuid=True), primary_key=True, default=uuid4
    )
    source: Mapped[str] = mapped_column(String(64), nullable=False)
    instrument: Mapped[str] = mapped_column(String(32), nullable=False)
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    collection_slot_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    kind: Mapped[str] = mapped_column(String(64), nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String(64), nullable=False)
    numeric_value: Mapped[Decimal | None] = mapped_column(Numeric(asdecimal=True))
    unit: Mapped[str | None] = mapped_column(String(32))
    snapshot: Mapped[dict[str, object]] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class DerivedFeatureRecord(Base):
    """由版本化确定性公式计算出的窗口指标。"""

    __tablename__ = "derived_features"
    __table_args__ = (
        UniqueConstraint(
            "instrument",
            "feature_type",
            "formula_version",
            "window_start",
            name="uq_derived_feature_formula_window",
        ),
        CheckConstraint(
            "instrument = 'BTC-USDT-SWAP'",
            name="ck_derived_features_supported_instrument",
        ),
    )

    id: Mapped[UUID] = mapped_column(
        PostgreSQLUUID(as_uuid=True), primary_key=True, default=uuid4
    )
    instrument: Mapped[str] = mapped_column(String(32), nullable=False)
    feature_type: Mapped[str] = mapped_column(String(64), nullable=False)
    formula_version: Mapped[str] = mapped_column(String(128), nullable=False)
    window_start: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    window_end: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    numeric_value: Mapped[float] = mapped_column(Float, nullable=False)
    unit: Mapped[str | None] = mapped_column(String(32))
    input_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    snapshot: Mapped[dict[str, object]] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class SignalRecord(Base):
    """可查询、可幂等恢复的信号主记录。"""

    __tablename__ = "signals"
    __table_args__ = (
        UniqueConstraint(
            "instrument",
            "rule_version",
            "window_start",
            name="uq_signals_instrument_rule_window",
        ),
        CheckConstraint(
            "instrument = 'BTC-USDT-SWAP'",
            name="ck_signals_supported_instrument",
        ),
        CheckConstraint(
            "status IN ('CANDIDATE', 'INVESTIGATING', 'NOTIFIED', "
            "'SUPPRESSED', 'INCONCLUSIVE', 'EVALUATED')",
            name="ck_signals_status",
        ),
        CheckConstraint("score >= 0 AND score <= 1", name="ck_signals_score"),
    )

    id: Mapped[UUID] = mapped_column(
        PostgreSQLUUID(as_uuid=True), primary_key=True, default=uuid4
    )
    idempotency_key: Mapped[str] = mapped_column(String(64), unique=True, nullable=False)
    instrument: Mapped[str] = mapped_column(String(32), nullable=False)
    rule_version: Mapped[str] = mapped_column(String(128), nullable=False)
    window_start: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    window_end: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    evaluation_due_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_evaluation_due_default
    )
    status: Mapped[SignalStatus] = mapped_column(
        String(32), nullable=False, default=SignalStatus.CANDIDATE
    )
    summary: Mapped[str] = mapped_column(String(500), nullable=False)
    score: Mapped[float] = mapped_column(Float, nullable=False)
    snapshot: Mapped[dict[str, object]] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )


class EvidenceRefRecord(Base):
    """信号与 EvidencePort 稳定实体 ID 之间的引用。"""

    __tablename__ = "evidence_refs"
    __table_args__ = (
        UniqueConstraint("signal_id", "entity_id", name="uq_evidence_ref_signal_entity"),
    )

    id: Mapped[UUID] = mapped_column(
        PostgreSQLUUID(as_uuid=True), primary_key=True, default=uuid4
    )
    signal_id: Mapped[UUID] = mapped_column(
        PostgreSQLUUID(as_uuid=True), ForeignKey("signals.id", ondelete="CASCADE"), nullable=False
    )
    entity_id: Mapped[str] = mapped_column(String(255), nullable=False)
    evidence_kind: Mapped[str] = mapped_column(String(64), nullable=False)
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class InvestigationAttemptRecord(Base):
    """跨 PostgreSQL、模型和 Semantica 可租约恢复的一次调查 Saga。"""

    __tablename__ = "investigation_attempts"
    __table_args__ = (
        CheckConstraint(
            "phase IN ('PREPARED', 'CONTEXT_READY', 'EVIDENCE_READY', 'MODEL_COMPLETED', "
            "'DECISION_RECORDED', 'FINALIZED')",
            name="ck_investigation_attempts_phase",
        ),
        CheckConstraint(
            "lease_epoch >= 0",
            name="ck_investigation_attempts_lease_epoch",
        ),
        CheckConstraint(
            "(lease_owner IS NULL) = (lease_expires_at IS NULL)",
            name="ck_investigation_attempts_lease_pair",
        ),
    )

    id: Mapped[UUID] = mapped_column(
        PostgreSQLUUID(as_uuid=True), primary_key=True, default=uuid4
    )
    signal_id: Mapped[UUID] = mapped_column(
        PostgreSQLUUID(as_uuid=True),
        ForeignKey("signals.id", ondelete="CASCADE"),
        unique=True,
        nullable=False,
    )
    attempt_key: Mapped[str] = mapped_column(String(64), unique=True, nullable=False)
    phase: Mapped[InvestigationPhase] = mapped_column(String(32), nullable=False)
    request_snapshot: Mapped[dict[str, object]] = mapped_column(JSONB, nullable=False)
    evidence_plan: Mapped[dict[str, object]] = mapped_column(JSONB, nullable=False)
    validated_result: Mapped[dict[str, object] | None] = mapped_column(JSONB)
    decision_payload: Mapped[dict[str, object] | None] = mapped_column(JSONB)
    decision_ref: Mapped[dict[str, object] | None] = mapped_column(JSONB)
    context_snapshot: Mapped[dict[str, object] | None] = mapped_column(JSONB)
    model_request_snapshot: Mapped[dict[str, object] | None] = mapped_column(JSONB)
    lease_owner: Mapped[str | None] = mapped_column(String(64))
    lease_epoch: Mapped[int] = mapped_column(nullable=False, default=0, server_default="0")
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_error_type: Mapped[str | None] = mapped_column(String(255))
    model_completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    semantica_completed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    finalized_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )


class NotificationAttemptRecord(Base):
    """向 Web 或飞书发送信号卡片的一次结果。"""

    __tablename__ = "notification_attempts"
    __table_args__ = (
        Index(
            "uq_notification_success_per_channel",
            "signal_id",
            "channel",
            unique=True,
            postgresql_where=text("status = 'SUCCEEDED'"),
        ),
        CheckConstraint("channel IN ('WEB', 'FEISHU')", name="ck_notifications_channel"),
        CheckConstraint(
            "status IN ('PENDING', 'SUCCEEDED', 'FAILED', 'UNKNOWN')",
            name="ck_notifications_status",
        ),
        CheckConstraint("attempt_count >= 1", name="ck_notifications_attempt_count"),
        Index(
            "ix_notification_due_failed",
            "next_attempt_at",
            "signal_id",
            postgresql_where=text("status = 'FAILED' AND next_attempt_at IS NOT NULL"),
        ),
        Index(
            "uq_notification_delivery_barrier",
            "signal_id",
            "channel",
            unique=True,
            postgresql_where=text("status IN ('PENDING', 'SUCCEEDED', 'UNKNOWN')"),
        ),
    )

    id: Mapped[UUID] = mapped_column(
        PostgreSQLUUID(as_uuid=True), primary_key=True, default=uuid4
    )
    signal_id: Mapped[UUID] = mapped_column(
        PostgreSQLUUID(as_uuid=True), ForeignKey("signals.id", ondelete="CASCADE"), nullable=False
    )
    channel: Mapped[NotificationChannel] = mapped_column(String(16), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String(64), unique=True, nullable=False)
    provider_message_id: Mapped[str | None] = mapped_column(String(255))
    delivered_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    error_message: Mapped[str | None] = mapped_column(String(1000))
    response_snapshot: Mapped[dict[str, object]] = mapped_column(
        JSONB, nullable=False, default=dict
    )
    attempt_count: Mapped[int] = mapped_column(nullable=False, default=1, server_default="1")
    next_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )


class UserFeedbackRecord(Base):
    """用户对一个信号给出的去重反馈。"""

    __tablename__ = "user_feedback"
    __table_args__ = (
        UniqueConstraint("signal_id", "feedback_type", name="uq_feedback_signal_type"),
    )

    id: Mapped[UUID] = mapped_column(
        PostgreSQLUUID(as_uuid=True), primary_key=True, default=uuid4
    )
    signal_id: Mapped[UUID] = mapped_column(
        PostgreSQLUUID(as_uuid=True), ForeignKey("signals.id", ondelete="CASCADE"), nullable=False
    )
    feedback_type: Mapped[str] = mapped_column(String(64), nullable=False)
    comment: Mapped[str | None] = mapped_column(String(1000))
    snapshot: Mapped[dict[str, object]] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )


class SignalOutcomeRecord(Base):
    """观察窗口结束后对信号记录的一次实际结果评估。"""

    __tablename__ = "signal_outcomes"
    __table_args__ = (
        CheckConstraint(
            "direction IN ('UP', 'DOWN', 'FLAT')",
            name="ck_signal_outcomes_direction",
        ),
    )

    id: Mapped[UUID] = mapped_column(
        PostgreSQLUUID(as_uuid=True), primary_key=True, default=uuid4
    )
    signal_id: Mapped[UUID] = mapped_column(
        PostgreSQLUUID(as_uuid=True),
        ForeignKey("signals.id", ondelete="CASCADE"),
        unique=True,
        nullable=False,
    )
    evaluated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    evaluation_window_end: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    direction: Mapped[str] = mapped_column(String(16), nullable=False)
    realized_return_pct: Mapped[float] = mapped_column(Float, nullable=False)
    max_abs_move_pct: Mapped[float] = mapped_column(Float, nullable=False)
    snapshot: Mapped[dict[str, object]] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )


class PostDecisionEvidenceOutboxRecord(Base):
    """Outcome 或 UserFeedback 写入 Semantica 的可恢复不可变意图。"""

    __tablename__ = "post_decision_evidence_outbox"
    __table_args__ = (
        UniqueConstraint(
            "aggregate_kind",
            "aggregate_id",
            name="uq_post_decision_outbox_aggregate",
        ),
        CheckConstraint(
            "aggregate_kind IN ('OUTCOME', 'USER_FEEDBACK')",
            name="ck_post_decision_outbox_kind",
        ),
        CheckConstraint(
            "status IN ('PENDING', 'RECORDED')",
            name="ck_post_decision_outbox_status",
        ),
        CheckConstraint(
            "lease_epoch >= 0",
            name="ck_post_decision_outbox_lease_epoch",
        ),
        CheckConstraint(
            "(lease_owner IS NULL) = (lease_expires_at IS NULL)",
            name="ck_post_decision_outbox_lease_pair",
        ),
        Index(
            "ix_post_decision_outbox_pending",
            "status",
            "created_at",
            "id",
            postgresql_where=text("status = 'PENDING'"),
        ),
    )

    id: Mapped[UUID] = mapped_column(
        PostgreSQLUUID(as_uuid=True), primary_key=True, default=uuid4
    )
    signal_id: Mapped[UUID] = mapped_column(
        PostgreSQLUUID(as_uuid=True),
        ForeignKey("signals.id", ondelete="CASCADE"),
        nullable=False,
    )
    aggregate_kind: Mapped[str] = mapped_column(String(32), nullable=False)
    aggregate_id: Mapped[UUID] = mapped_column(
        PostgreSQLUUID(as_uuid=True), nullable=False
    )
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="PENDING")
    payload: Mapped[dict[str, object]] = mapped_column(JSONB, nullable=False)
    evidence_ref: Mapped[dict[str, object] | None] = mapped_column(JSONB)
    lease_owner: Mapped[str | None] = mapped_column(String(64))
    lease_epoch: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_error_type: Mapped[str | None] = mapped_column(String(255))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )
