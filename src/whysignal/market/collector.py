"""完整性优先的 OKX 行情采集与 observation 持久化编排。"""

from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal

from whysignal.evidence.models import JsonValue
from whysignal.market.models import (
    SUPPORTED_INSTRUMENT,
    MarketDataError,
    MarketSnapshot,
)
from whysignal.market.ports import MarketDataPort, MarketObservationWriter
from whysignal.persistence.market_observation_keys import normalize_gap_endpoint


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
        max_clock_skew_seconds: float = 1.0,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        """配置同周期最大偏差和相对采集时刻的最大陈旧秒数。"""
        if max_timestamp_skew_seconds < 0:
            raise ValueError("max_timestamp_skew_seconds 不能为负数")
        if max_staleness_seconds < 0:
            raise ValueError("max_staleness_seconds 不能为负数")
        if max_clock_skew_seconds < 0:
            raise ValueError("max_clock_skew_seconds 不能为负数")
        self._data_port = data_port
        self._observation_writer = observation_writer
        self._max_timestamp_skew_seconds = max_timestamp_skew_seconds
        self._max_staleness_seconds = max_staleness_seconds
        self._max_clock_skew_seconds = max_clock_skew_seconds
        self._clock = clock or (lambda: datetime.now(UTC))

    async def collect(self, as_of: datetime | None = None) -> MarketSnapshot:
        """采集完整快照；任一读取、完整性或时效性失败都会记录 gap 并抛错。"""
        cycle_started_at = as_of or self._clock()
        _require_utc(cycle_started_at, "as_of")
        try:
            snapshot = await self._data_port.fetch_snapshot(SUPPORTED_INSTRUMENT, cycle_started_at)
            # 端点时间戳可能有毫秒级抖动；采集周期才是后续窗口完整性使用的稳定 slot。
            snapshot = replace(snapshot, collection_slot_at=cycle_started_at)
            validation_completed_at = self._clock()
            _require_utc(validation_completed_at, "validation_completed_at")
            _validate_snapshot(
                snapshot,
                validation_completed_at=validation_completed_at,
                max_timestamp_skew_seconds=self._max_timestamp_skew_seconds,
                max_staleness_seconds=self._max_staleness_seconds,
                max_clock_skew_seconds=self._max_clock_skew_seconds,
            )
        except MarketCollectionFailed as error:
            await self._record_gap(cycle_started_at, error.category, error.details)
            raise
        except MarketDataError as error:
            details: dict[str, JsonValue] = {
                "reason": str(error),
                "endpoint": error.endpoint,
            }
            await self._record_gap(cycle_started_at, error.category, details)
            raise MarketCollectionFailed(error.category, str(error)) from error

        try:
            await self._persist_snapshot(snapshot)
        except Exception as error:  # noqa: BLE001 - PG/驱动故障必须形成独立 gap
            failure = MarketCollectionFailed(
                "PERSISTENCE_ERROR",
                "atomic snapshot persistence failed",
                details={"error_type": type(error).__name__},
            )
            await self._record_gap(cycle_started_at, failure.category, failure.details)
            raise failure from error
        return snapshot

    async def _persist_snapshot(self, snapshot: MarketSnapshot) -> None:
        """仅在四项均存在且同周期新鲜时，才将它们分别以稳定 kind 幂等入库。"""
        _required_values(snapshot)
        if snapshot.collection_slot_at is None:  # pragma: no cover - collect 已显式绑定周期槽
            raise RuntimeError("完整市场快照缺少 collection_slot_at")
        await self._observation_writer.write_snapshot(snapshot)

    async def _record_gap(
        self, collected_at: datetime, category: str, details: dict[str, JsonValue]
    ) -> None:
        """复用既有 market_observations 保存缺口，不吞掉导致规则误触发的异常。"""
        snapshot: dict[str, JsonValue] = {"category": category, **details}
        snapshot["endpoint"] = normalize_gap_endpoint(snapshot.get("endpoint"))
        await self._observation_writer.write_gap(
            collected_at=collected_at,
            category=category,
            details=snapshot,
        )


def _validate_snapshot(
    snapshot: MarketSnapshot,
    *,
    validation_completed_at: datetime,
    max_timestamp_skew_seconds: float,
    max_staleness_seconds: float,
    max_clock_skew_seconds: float,
) -> None:
    """验证字段完整、同周期，并相对请求完成时刻检查新鲜度与时钟偏差。"""
    missing_fields = snapshot.missing_fields()
    if missing_fields:
        raise MarketCollectionFailed(
            "MISSING_FIELDS",
            ",".join(missing_fields),
            details={"missing_fields": list(missing_fields)},
        )
    price, volume_24h, open_interest, funding_rate = _required_values(snapshot)
    values = {
        "price": price,
        "volume_24h": volume_24h,
        "open_interest": open_interest,
        "funding_rate": funding_rate,
    }
    invalid_finite = tuple(name for name, value in values.items() if not value.is_finite())
    invalid_positive = tuple(
        name
        for name in ("price", "volume_24h", "open_interest")
        if values[name].is_finite() and values[name] <= 0
    )
    if invalid_finite or invalid_positive:
        invalid_fields = tuple(dict.fromkeys((*invalid_finite, *invalid_positive)))
        raise MarketCollectionFailed(
            "INVALID_NUMERIC_VALUE",
            ",".join(invalid_fields),
            details={"invalid_fields": list(invalid_fields)},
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
        age_seconds = (validation_completed_at - observed_at).total_seconds()
        if age_seconds < -max_clock_skew_seconds:
            raise MarketCollectionFailed(
                "FUTURE_DATA",
                f"observed_at={observed_at.isoformat()}",
                details={
                    "observed_at": observed_at.isoformat(),
                    "validation_completed_at": validation_completed_at.isoformat(),
                },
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
