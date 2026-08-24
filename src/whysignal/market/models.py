"""市场采集的纯领域模型与可分类异常。"""

from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal

SUPPORTED_INSTRUMENT = "BTC-USDT-SWAP"


class MarketDataError(RuntimeError):
    """公共市场数据读取失败，category 可用于审计和监控归类。"""

    def __init__(self, message: str, *, category: str, endpoint: str | None = None) -> None:
        super().__init__(message)
        self.category = category
        self.endpoint = endpoint


class OkxResponseError(MarketDataError):
    """OKX 已返回业务响应，但 code 不等于成功码。"""

    def __init__(self, code: str, message: str, endpoint: str) -> None:
        super().__init__(
            f"OKX 响应失败：code={code}, message={message}",
            category="OKX_RESPONSE_ERROR",
            endpoint=endpoint,
        )
        self.code = code


class OkxPayloadError(MarketDataError):
    """OKX 响应结构、数据完整性或标的与契约不一致。"""


class OkxRequestError(MarketDataError):
    """重试耗尽后仍无法获得公共行情响应。"""


@dataclass(frozen=True, slots=True)
class MarketSnapshot:
    """同一采集周期内的价格、成交量、持仓量和资金费率原始快照。"""

    instrument: str
    price: Decimal | None
    volume_24h: Decimal | None
    open_interest: Decimal | None
    funding_rate: Decimal | None
    price_observed_at: datetime
    open_interest_observed_at: datetime
    funding_observed_at: datetime
    collection_slot_at: datetime | None = None
    volume_observed_at: datetime | None = None

    def __post_init__(self) -> None:
        """拒绝非唯一标的和非 UTC 时间，避免后续新鲜度计算失真。"""
        if self.instrument != SUPPORTED_INSTRUMENT:
            raise ValueError("WhySignal v0.1 只支持 BTC-USDT-SWAP")
        for field_name, value in (
            ("price_observed_at", self.price_observed_at),
            ("volume_observed_at", self.volume_observed_at or self.price_observed_at),
            ("open_interest_observed_at", self.open_interest_observed_at),
            ("funding_observed_at", self.funding_observed_at),
        ):
            _require_utc(value, field_name)
        if self.collection_slot_at is not None:
            _require_utc(self.collection_slot_at, "collection_slot_at")

    def missing_fields(self) -> tuple[str, ...]:
        """返回不完整指标名；采集器必须失败关闭，不能补用旧值。"""
        return tuple(
            field_name
            for field_name, value in (
                ("price", self.price),
                ("volume_24h", self.volume_24h),
                ("open_interest", self.open_interest),
                ("funding_rate", self.funding_rate),
            )
            if value is None
        )

    def timestamps(self) -> tuple[datetime, datetime, datetime, datetime]:
        """返回四个组件的数据时间，用于原子快照 cutoff、偏差与陈旧检查。"""
        return (
            self.price_observed_at,
            self.volume_observed_at or self.price_observed_at,
            self.open_interest_observed_at,
            self.funding_observed_at,
        )

    def data_available_at(self) -> datetime:
        """返回本次原子快照四组件全部可见的稳定事件时间 cutoff。"""
        return max(self.timestamps())


def _require_utc(value: datetime, field_name: str) -> None:
    """验证时间既带时区又精确使用 UTC。"""
    if value.tzinfo is None or value.utcoffset() != UTC.utcoffset(value):
        raise ValueError(f"{field_name} 必须使用 UTC aware datetime")
