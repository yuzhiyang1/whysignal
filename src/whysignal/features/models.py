"""版本化指标计算的纯值对象。"""

from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal

from whysignal.market.models import SUPPORTED_INSTRUMENT, MarketSnapshot


@dataclass(frozen=True, slots=True)
class FeatureWindow:
    """一段待计算的 UTC 市场快照窗口；引擎负责验证其完整性和覆盖范围。"""

    window_start: datetime
    window_end: datetime
    snapshots: tuple[MarketSnapshot, ...]
    instrument: str = SUPPORTED_INSTRUMENT

    def __post_init__(self) -> None:
        """拒绝越过唯一标的和 UTC 时间边界的调用参数。"""
        if self.instrument != SUPPORTED_INSTRUMENT:
            raise ValueError("WhySignal v0.1 只支持 BTC-USDT-SWAP")
        _require_utc(self.window_start, "window_start")
        _require_utc(self.window_end, "window_end")
        if self.window_end <= self.window_start:
            raise ValueError("window_end 必须晚于 window_start")


@dataclass(frozen=True, slots=True)
class FeatureResult:
    """固定公式版本在一个完整窗口内计算出的确定性指标。"""

    formula_version: str
    instrument: str
    window_start: datetime
    window_end: datetime
    latest_observed_at: datetime
    oi_change_pct: Decimal
    price_change_pct: Decimal
    negative_funding_count: int
    funding_sample_count: int
    realized_range_pct: Decimal

    def __post_init__(self) -> None:
        """确保结果可作为后续规则与持久化的稳定 UTC 数值事实。"""
        if self.instrument != SUPPORTED_INSTRUMENT:
            raise ValueError("WhySignal v0.1 只支持 BTC-USDT-SWAP")
        for field_name, value in (
            ("window_start", self.window_start),
            ("window_end", self.window_end),
            ("latest_observed_at", self.latest_observed_at),
        ):
            _require_utc(value, field_name)
        if self.window_end <= self.window_start:
            raise ValueError("window_end 必须晚于 window_start")


# 保留直观别名，避免规则层暴露引擎内部命名。
FeatureSet = FeatureResult


def _require_utc(value: datetime, field_name: str) -> None:
    """只接受明确使用 UTC 的时间，避免历史回放混入本地时区。"""
    if value.tzinfo is None or value.utcoffset() != UTC.utcoffset(value):
        raise ValueError(f"{field_name} 必须使用 UTC aware datetime")
