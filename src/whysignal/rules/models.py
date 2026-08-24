"""候选规则的版本化配置和可审计输出值对象。"""

from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal

from whysignal.market.models import SUPPORTED_INSTRUMENT


@dataclass(frozen=True, slots=True)
class ShortCrowdingConfig:
    """空头拥挤候选规则的显式演示阈值，不能被解释为已验证策略。"""

    version: str
    validation_status: str
    window_minutes: int
    min_oi_change_pct: Decimal
    max_price_change_pct: Decimal
    required_negative_funding_samples: int
    max_staleness_seconds: int

    def __post_init__(self) -> None:
        """冻结 v0.1 唯一规则和未验证默认值，拒绝无意义或非有限阈值。"""
        if self.version != "short_crowding.v1":
            raise ValueError("WhySignal v0.1 只支持 short_crowding.v1")
        if self.validation_status != "UNVALIDATED_DEMO_DEFAULT":
            raise ValueError("默认规则必须标记 UNVALIDATED_DEMO_DEFAULT")
        if self.window_minutes <= 0:
            raise ValueError("window_minutes 必须为正数")
        if self.required_negative_funding_samples <= 0:
            raise ValueError("required_negative_funding_samples 必须为正数")
        if self.max_staleness_seconds < 0:
            raise ValueError("max_staleness_seconds 不能为负数")
        for field_name, value in (
            ("min_oi_change_pct", self.min_oi_change_pct),
            ("max_price_change_pct", self.max_price_change_pct),
        ):
            if not value.is_finite():
                raise ValueError(f"{field_name} 必须是有限 Decimal")


@dataclass(frozen=True, slots=True)
class RuleCondition:
    """一个规则条件的实际值、阈值和通过结果，供候选依据链审计。"""

    name: str
    actual: Decimal | int | str
    threshold: Decimal | int | str
    passed: bool


@dataclass(frozen=True, slots=True)
class CandidateObservation:
    """规则命中的候选观察事件，明确不包含价格预测或交易建议。"""

    instrument: str
    rule_version: str
    window_start: datetime
    window_end: datetime
    summary: str
    idempotency_key: str

    def __post_init__(self) -> None:
        """验证候选事件可用于后续持久化的唯一标的、UTC 窗口和 SHA-256 键。"""
        if self.instrument != SUPPORTED_INSTRUMENT:
            raise ValueError("WhySignal v0.1 只支持 BTC-USDT-SWAP")
        for field_name, value in (
            ("window_start", self.window_start),
            ("window_end", self.window_end),
        ):
            if value.tzinfo is None or value.utcoffset() != UTC.utcoffset(value):
                raise ValueError(f"{field_name} 必须使用 UTC aware datetime")
        if self.window_end <= self.window_start:
            raise ValueError("window_end 必须晚于 window_start")
        if len(self.idempotency_key) != 64 or any(
            character not in "0123456789abcdef" for character in self.idempotency_key
        ):
            raise ValueError("idempotency_key 必须是小写 SHA-256 十六进制字符串")


@dataclass(frozen=True, slots=True)
class ShortCrowdingResult:
    """一次规则评估的完整可解释结果；未命中时 candidate 为 None。"""

    rule_version: str
    validation_status: str
    instrument: str
    window_start: datetime
    window_end: datetime
    idempotency_key: str
    matched: bool
    conditions: tuple[RuleCondition, ...]
    candidate: CandidateObservation | None
