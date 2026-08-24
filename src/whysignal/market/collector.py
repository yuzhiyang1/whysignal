"""完整性优先的 OKX 行情采集与 observation 持久化编排。"""

from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal

from whysignal.evidence.models import JsonValue
from whysignal.market.models import (
    SUPPORTED_INSTRUMENT,
    MarketDataError,
    MarketSnapshot,
)
from whysignal.market.ports import MarketDataPort, MarketObservationWriter


class MarketCollectionFailed(RuntimeError):
    """采集未形成完整可信快照；category 已被作为 observation gap 审计。"""

    def __init__(
        self, category: str, message: str, *, details: dict[str, JsonValue] | None = None
    ) -> None:
        super().__init__(f"{category}: {message}")
        self.category = category
        self.details = details or {}


class MarketCollector:
    """把受控公共数据规范化结果检查后幂等写入 Task 3 observation 仓储。"""

    def __init__(
        self,
        data_port: MarketDataPort,
        observation_writer: MarketObservationWriter,
        *,
        max_timestamp_skew_seconds: float = 5.0,
        max_staleness_seconds: float = 30.0,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        """配置同周期最大偏差和相对采集时刻的最大陈旧秒数。"""
        if max_timestamp_skew_seconds < 0:
            raise ValueError("max_timestamp_skew_seconds 不能为负数")
        if max_staleness_seconds < 0:
            raise ValueError("max_staleness_seconds 不能为负数")
        self._data_port = data_port
        self._observation_writer = observation_writer
        self._max_timestamp_skew_seconds = max_timestamp_skew_seconds
        self._max_staleness_seconds = max_staleness_seconds
        self._clock = clock or (lambda: datetime.now(UTC))

    async def collect(self, as_of: datetime | None = None) -> MarketSnapshot:
        """采集完整快照；任一读取、完整性或时效性失败都会记录 gap 并抛错。"""
        collected_at = as_of or self._clock()
        _require_utc(collected_at, "as_of")
        try:
            snapshot = await self._data_port.fetch_snapshot(SUPPORTED_INSTRUMENT, collected_at)
            _validate_snapshot(
                snapshot,
                as_of=collected_at,
                max_timestamp_skew_seconds=self._max_timestamp_skew_seconds,
                max_staleness_seconds=self._max_staleness_seconds,
            )
        except MarketCollectionFailed as error:
            await self._record_gap(collected_at, error.category, error.details)
            raise
        except MarketDataError as error:
            details: dict[str, JsonValue] = {
                "reason": str(error),
                "endpoint": error.endpoint,
            }
            await self._record_gap(collected_at, error.category, details)
            raise MarketCollectionFailed(error.category, str(error)) from error

        await self._persist_snapshot(snapshot)
        return snapshot

    async def _persist_snapshot(self, snapshot: MarketSnapshot) -> None:
        """仅在四项均存在且同周期新鲜时，才将它们分别以稳定 kind 幂等入库。"""
        price, volume_24h, open_interest, funding_rate = _required_values(snapshot)
        observations = (
            ("PRICE", price, "USDT", snapshot.price_observed_at),
            ("VOLUME_24H", volume_24h, "CONTRACT", snapshot.price_observed_at),
            ("OPEN_INTEREST", open_interest, "CONTRACT", snapshot.open_interest_observed_at),
            ("FUNDING_RATE", funding_rate, "RATE", snapshot.funding_observed_at),
        )
        for kind, value, unit, observed_at in observations:
            await self._observation_writer.get_or_create(
                source="OKX",
                instrument=snapshot.instrument,
                observed_at=observed_at,
                kind=kind,
                # Task 3 既有列是 Float；精确 Decimal 同时以字符串留在 JSON 快照供审计。
                numeric_value=float(value),
                unit=unit,
                snapshot={"decimal_value": str(value)},
            )

    async def _record_gap(
        self, collected_at: datetime, category: str, details: dict[str, JsonValue]
    ) -> None:
        """复用既有 market_observations 保存缺口，不吞掉导致规则误触发的异常。"""
        snapshot: dict[str, JsonValue] = {"category": category, **details}
        await self._observation_writer.get_or_create(
            source="OKX",
            instrument=SUPPORTED_INSTRUMENT,
            observed_at=collected_at,
            kind="COLLECTION_GAP",
            numeric_value=None,
            unit=None,
            snapshot=snapshot,
        )


def _validate_snapshot(
    snapshot: MarketSnapshot,
    *,
    as_of: datetime,
    max_timestamp_skew_seconds: float,
    max_staleness_seconds: float,
) -> None:
    """验证字段完整、三端点时间同周期且全部相对采集时间新鲜。"""
    missing_fields = snapshot.missing_fields()
    if missing_fields:
        raise MarketCollectionFailed(
            "MISSING_FIELDS",
            ",".join(missing_fields),
            details={"missing_fields": list(missing_fields)},
        )
    timestamps = snapshot.timestamps()
    skew_seconds = (max(timestamps) - min(timestamps)).total_seconds()
    if skew_seconds > max_timestamp_skew_seconds:
        raise MarketCollectionFailed(
            "TIMESTAMP_SKEW",
            f"timestamp_skew_seconds={skew_seconds}",
            details={"timestamp_skew_seconds": skew_seconds},
        )
    for observed_at in timestamps:
        age_seconds = (as_of - observed_at).total_seconds()
        if age_seconds < 0:
            raise MarketCollectionFailed(
                "FUTURE_DATA",
                f"observed_at={observed_at.isoformat()}",
                details={"observed_at": observed_at.isoformat()},
            )
        if age_seconds > max_staleness_seconds:
            raise MarketCollectionFailed(
                "STALE_DATA",
                f"age_seconds={age_seconds}",
                details={"age_seconds": age_seconds},
            )


def _required_values(snapshot: MarketSnapshot) -> tuple[Decimal, Decimal, Decimal, Decimal]:
    """在完整性校验后收窄可选数值，防止持久化阶段误写空值。"""
    values = (snapshot.price, snapshot.volume_24h, snapshot.open_interest, snapshot.funding_rate)
    if any(value is None for value in values):  # pragma: no cover - collect 已先校验完整性
        raise RuntimeError("不完整行情不能持久化")
    price, volume_24h, open_interest, funding_rate = values
    assert price is not None
    assert volume_24h is not None
    assert open_interest is not None
    assert funding_rate is not None
    return price, volume_24h, open_interest, funding_rate


def _require_utc(value: datetime, field_name: str) -> None:
    """拒绝无时区或非 UTC 采集时刻。"""
    if value.tzinfo is None or value.utcoffset() != UTC.utcoffset(value):
        raise ValueError(f"{field_name} 必须使用 UTC aware datetime")
