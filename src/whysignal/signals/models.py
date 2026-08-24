"""信号领域的稳定值对象。"""

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import Literal
from uuid import UUID

from whysignal.evidence.models import JsonValue

type SignalInstrument = Literal["BTC-USDT-SWAP"]


class SignalStatus(StrEnum):
    """信号从规则命中到事后评估的生命周期状态。"""

    CANDIDATE = "CANDIDATE"
    INVESTIGATING = "INVESTIGATING"
    NOTIFIED = "NOTIFIED"
    SUPPRESSED = "SUPPRESSED"
    INCONCLUSIVE = "INCONCLUSIVE"
    EVALUATED = "EVALUATED"


class InvestigationPhase(StrEnum):
    """可恢复调查 attempt 从准备到终态提交的持久化阶段。"""

    PREPARED = "PREPARED"
    CONTEXT_READY = "CONTEXT_READY"
    EVIDENCE_READY = "EVIDENCE_READY"
    MODEL_COMPLETED = "MODEL_COMPLETED"
    DECISION_RECORDED = "DECISION_RECORDED"
    FINALIZED = "FINALIZED"


class NotificationChannel(StrEnum):
    """v0.1 可发送信号卡片的渠道。"""

    WEB = "WEB"
    FEISHU = "FEISHU"


@dataclass(frozen=True, slots=True)
class SuccessfulNotification:
    """外部渠道已经确认成功的一次通知。"""

    signal_id: UUID
    channel: NotificationChannel
    delivered_at: datetime
    provider_message_id: str
    response_snapshot: Mapping[str, JsonValue] = field(default_factory=dict)

    def __post_init__(self) -> None:
        """拒绝无时区时间和缺失的渠道消息 ID。"""
        _require_utc(self.delivered_at, "delivered_at")
        if not self.provider_message_id.strip():
            raise ValueError("provider_message_id 不能为空")


@dataclass(frozen=True, slots=True)
class SignalCandidate:
    """规则在一个 UTC 时间窗口内产生的候选信号。"""

    rule_version: str
    window_start: datetime
    window_end: datetime
    summary: str
    score: float
    snapshot: Mapping[str, JsonValue] = field(default_factory=dict)
    instrument: SignalInstrument = "BTC-USDT-SWAP"

    def __post_init__(self) -> None:
        """拒绝越界标的、非 UTC 时间及无效分数。"""
        if self.instrument != "BTC-USDT-SWAP":
            raise ValueError("WhySignal v0.1 只支持 BTC-USDT-SWAP")
        _require_utc(self.window_start, "window_start")
        _require_utc(self.window_end, "window_end")
        if self.window_end <= self.window_start:
            raise ValueError("window_end 必须晚于 window_start")
        if not self.rule_version.strip():
            raise ValueError("rule_version 不能为空")
        if not self.summary.strip():
            raise ValueError("summary 不能为空")
        if not 0 <= self.score <= 1:
            raise ValueError("score 必须位于 0 到 1 之间")


def _require_utc(value: datetime, field_name: str) -> None:
    """确保领域时间明确使用 UTC。"""
    if value.tzinfo is None or value.utcoffset() != UTC.utcoffset(value):
        raise ValueError(f"{field_name} 必须使用 UTC")
