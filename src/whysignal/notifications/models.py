"""通知服务的稳定卡片、回执与结果模型。"""

from datetime import UTC, datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator


class NotificationClaim(BaseModel):
    """通知卡片中的一条事实及稳定依据引用。"""

    model_config = ConfigDict(extra="forbid", frozen=True)

    claim: str = Field(min_length=1)
    evidence_refs: list[str]


class SignalNotificationCard(BaseModel):
    """Web 与飞书共享的完整信号依据摘要。"""

    model_config = ConfigDict(extra="forbid", frozen=True)

    signal_id: UUID
    instrument: Literal["BTC-USDT-SWAP"]
    summary: str
    data_as_of: datetime
    latest_observed_at: datetime
    oldest_component_observed_at: datetime
    data_age_seconds: float
    data_freshness_threshold_seconds: float = Field(ge=0)
    validation_status: str
    validation_warning: str | None
    confirmed_facts: list[NotificationClaim]
    supporting_evidence: list[NotificationClaim]
    counter_evidence: list[NotificationClaim]
    unknowns: list[str]
    explanation: str
    confidence: float = Field(ge=0, le=1)
    next_conditions: list[str]
    evidence_url: str
    feedback_url: str
    disclaimer: str

    @field_validator(
        "data_as_of", "latest_observed_at", "oldest_component_observed_at"
    )
    @classmethod
    def require_utc(cls, value: datetime) -> datetime:
        """飞书卡片只展示明确 UTC 的市场事实时间。"""
        if value.tzinfo is None or value.utcoffset() != UTC.utcoffset(value):
            raise ValueError("通知时间必须使用 UTC")
        return value


class NotificationReceipt(BaseModel):
    """外部渠道确认成功后返回的最小回执。"""

    model_config = ConfigDict(extra="forbid", frozen=True)

    provider_message_id: str = Field(min_length=1)
    delivered_at: datetime
    http_status: int = Field(ge=200, lt=300)

    @field_validator("delivered_at")
    @classmethod
    def require_delivered_at_utc(cls, value: datetime) -> datetime:
        """成功投递时间必须使用 UTC。"""
        if value.tzinfo is None or value.utcoffset() != UTC.utcoffset(value):
            raise ValueError("delivered_at 必须使用 UTC")
        return value


class NotificationDeliveryOutcome(BaseModel):
    """通知调用方可据此区分成功、失败与配置跳过。"""

    model_config = ConfigDict(extra="forbid", frozen=True)

    signal_id: UUID
    status: Literal["SUCCEEDED", "FAILED", "UNKNOWN", "SKIPPED"]
    attempt_id: UUID | None = None
    retryable: bool = False
    reason: str | None = None
