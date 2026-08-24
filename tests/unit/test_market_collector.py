"""市场采集器的完整性、时效性和失败关闭行为测试。"""

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import httpx
import pytest

from whysignal.market.collector import MarketCollectionFailed, MarketCollector
from whysignal.market.models import MarketDataError, MarketSnapshot
from whysignal.market.okx_client import OkxPublicMarketClient

AS_OF = datetime(2026, 8, 24, 10, 0, 2, tzinfo=UTC)


@pytest.mark.asyncio
async def test_collect_persists_complete_snapshot_idempotently() -> None:
    """完整且新鲜的三端点数据应保存为四条原始市场观察并返回快照。"""
    writer = FakeObservationWriter()
    collector = MarketCollector(FakeMarketDataPort(_snapshot()), writer, clock=lambda: AS_OF)

    result = await collector.collect(AS_OF)

    assert result == replace(_snapshot(), collection_slot_at=AS_OF)
    assert [(item["kind"], item["numeric_value"]) for item in writer.writes] == [
        ("PRICE", Decimal("64234.5")),
        ("VOLUME_24H", Decimal("123456.789")),
        ("OPEN_INTEREST", Decimal("2500000.125")),
        ("FUNDING_RATE", Decimal("0.00010000")),
    ]
    assert all(item["source"] == "OKX" for item in writer.writes)
    assert all(item["collection_slot_at"] == AS_OF for item in writer.writes)


@pytest.mark.asyncio
async def test_collect_accepts_response_timestamp_between_cycle_start_and_completion() -> None:
    """请求期间到达的数据不能因晚于 cycle 起点一毫秒而被错误判为未来数据。"""
    cycle_started_at = datetime(2026, 8, 24, 10, 0, tzinfo=UTC)
    validation_completed_at = cycle_started_at + timedelta(seconds=1)
    response_during_request = replace(
        _snapshot(),
        price_observed_at=cycle_started_at + timedelta(milliseconds=1),
        open_interest_observed_at=cycle_started_at + timedelta(milliseconds=2),
        funding_observed_at=cycle_started_at + timedelta(milliseconds=3),
    )
    writer = FakeObservationWriter()
    collector = MarketCollector(
        FakeMarketDataPort(response_during_request),
        writer,
        clock=lambda: validation_completed_at,
    )

    result = await collector.collect(cycle_started_at)

    assert result == replace(response_during_request, collection_slot_at=cycle_started_at)
    assert result.timestamps() == response_during_request.timestamps()
    assert [item["kind"] for item in writer.writes] == [
        "PRICE",
        "VOLUME_24H",
        "OPEN_INTEREST",
        "FUNDING_RATE",
    ]


@pytest.mark.asyncio
async def test_collect_future_beyond_completion_clock_skew_fails_closed() -> None:
    """晚于请求完成时刻及明确时钟容忍度的数据必须失败并留下 gap。"""
    validation_completed_at = datetime(2026, 8, 24, 10, 0, 1, tzinfo=UTC)
    future_snapshot = replace(
        _snapshot(),
        price_observed_at=validation_completed_at + timedelta(seconds=2),
        open_interest_observed_at=validation_completed_at + timedelta(seconds=2),
        funding_observed_at=validation_completed_at + timedelta(seconds=2),
    )
    writer = FakeObservationWriter()
    collector = MarketCollector(
        FakeMarketDataPort(future_snapshot),
        writer,
        max_clock_skew_seconds=1,
        clock=lambda: validation_completed_at,
    )

    with pytest.raises(MarketCollectionFailed, match="FUTURE_DATA"):
        await collector.collect(AS_OF)

    assert writer.writes[0]["kind"] == "COLLECTION_GAP"
    assert writer.writes[0]["snapshot"]["category"] == "FUTURE_DATA"


@pytest.mark.asyncio
async def test_collect_missing_metric_fails_closed_and_records_gap() -> None:
    """任一指标缺失时不可返回部分或旧快照，必须写入可审计缺口。"""
    writer = FakeObservationWriter()
    incomplete = replace(_snapshot(), funding_rate=None)
    collector = MarketCollector(FakeMarketDataPort(incomplete), writer, clock=lambda: AS_OF)

    with pytest.raises(MarketCollectionFailed, match="MISSING_FIELDS"):
        await collector.collect(AS_OF)

    assert writer.writes == [
        {
            "source": "OKX",
            "instrument": "BTC-USDT-SWAP",
            "observed_at": AS_OF,
            "kind": "COLLECTION_GAP",
            "numeric_value": None,
            "unit": None,
            "snapshot": {
                "category": "MISSING_FIELDS",
                "missing_fields": ["funding_rate"],
                "endpoint": "NOT_APPLICABLE",
            },
        }
    ]


@pytest.mark.asyncio
async def test_collect_stale_data_fails_closed_and_records_gap() -> None:
    """超出最大陈旧阈值的数据不能伪装为本周期市场观察。"""
    writer = FakeObservationWriter()
    stale = replace(_snapshot(), funding_observed_at=AS_OF - timedelta(seconds=61))
    collector = MarketCollector(
        FakeMarketDataPort(stale),
        writer,
        max_staleness_seconds=60,
        max_timestamp_skew_seconds=60,
        clock=lambda: AS_OF,
    )

    with pytest.raises(MarketCollectionFailed, match="STALE_DATA"):
        await collector.collect(AS_OF)

    assert writer.writes[0]["kind"] == "COLLECTION_GAP"
    assert writer.writes[0]["snapshot"]["category"] == "STALE_DATA"


@pytest.mark.asyncio
async def test_collect_time_skew_fails_closed_and_records_gap() -> None:
    """三端点时间差超阈值时不能拼装成看似同周期的快照。"""
    writer = FakeObservationWriter()
    skewed = replace(_snapshot(), funding_observed_at=AS_OF - timedelta(seconds=7))
    collector = MarketCollector(
        FakeMarketDataPort(skewed), writer, max_timestamp_skew_seconds=5, clock=lambda: AS_OF
    )

    with pytest.raises(MarketCollectionFailed, match="TIMESTAMP_SKEW"):
        await collector.collect(AS_OF)

    assert writer.writes[0]["snapshot"]["category"] == "TIMESTAMP_SKEW"


@pytest.mark.parametrize(
    ("field_name", "value"),
    [
        ("price", Decimal("NaN")),
        ("volume_24h", Decimal("Infinity")),
        ("open_interest", Decimal("0")),
        ("price", Decimal("-1")),
        ("funding_rate", Decimal("-Infinity")),
    ],
)
@pytest.mark.asyncio
async def test_collect_invalid_numeric_domain_fails_closed_and_records_gap(
    field_name: str,
    value: Decimal,
) -> None:
    """任一非法 live 组件必须在原子写入前失败，并留下 COLLECTION_GAP。"""
    writer = FakeObservationWriter()
    invalid = replace(_snapshot(), **{field_name: value})
    collector = MarketCollector(FakeMarketDataPort(invalid), writer, clock=lambda: AS_OF)

    with pytest.raises(MarketCollectionFailed, match="INVALID_NUMERIC_VALUE"):
        await collector.collect(AS_OF)

    assert [item["kind"] for item in writer.writes] == ["COLLECTION_GAP"]
    assert writer.writes[0]["snapshot"]["category"] == "INVALID_NUMERIC_VALUE"


@pytest.mark.asyncio
async def test_collect_source_error_records_gap_and_does_not_return_snapshot() -> None:
    """请求重试耗尽后，采集器应留下 gap 审计而非交给下游规则一个旧快照。"""
    writer = FakeObservationWriter()
    collector = MarketCollector(FailingMarketDataPort(), writer, clock=lambda: AS_OF)

    with pytest.raises(MarketCollectionFailed, match="OKX_RETRY_EXHAUSTED"):
        await collector.collect(AS_OF)

    assert writer.writes[0]["kind"] == "COLLECTION_GAP"
    assert writer.writes[0]["snapshot"] == {
        "category": "OKX_RETRY_EXHAUSTED",
        "reason": "retry exhausted",
        "endpoint": "/api/v5/market/ticker",
    }


@pytest.mark.parametrize("invalid_endpoint", [123, ["/api/v5/market/ticker"]])
@pytest.mark.asyncio
async def test_collect_rejects_non_string_error_endpoint(invalid_endpoint: object) -> None:
    """数据端口若违反 endpoint 类型契约，collector 必须明确拒绝而非伪装成不适用。"""
    writer = FakeObservationWriter()
    collector = MarketCollector(
        InvalidEndpointMarketDataPort(invalid_endpoint),
        writer,
        clock=lambda: AS_OF,
    )

    with pytest.raises(ValueError, match="endpoint.*字符串"):
        await collector.collect(AS_OF)

    assert writer.writes == []


@pytest.mark.asyncio
async def test_collect_2xx_html_records_invalid_json_gap() -> None:
    """OKX 返回 200 HTML 时，collector 必须记录分类 gap 而非抛出原始解码错误。"""
    writer = FakeObservationWriter()

    def handler(request: httpx.Request) -> httpx.Response:
        del request
        return httpx.Response(200, content=b"<html>gateway</html>")

    async with OkxPublicMarketClient(transport=httpx.MockTransport(handler)) as client:
        collector = MarketCollector(client, writer, clock=lambda: AS_OF)
        with pytest.raises(MarketCollectionFailed, match="OKX_INVALID_JSON"):
            await collector.collect(AS_OF)

    assert writer.writes == [
        {
            "source": "OKX",
            "instrument": "BTC-USDT-SWAP",
            "observed_at": AS_OF,
            "kind": "COLLECTION_GAP",
            "numeric_value": None,
            "unit": None,
            "snapshot": {
                "category": "OKX_INVALID_JSON",
                "reason": "OKX 2xx 响应不是合法 JSON",
                "endpoint": "/api/v5/market/ticker",
            },
        }
    ]


class FakeMarketDataPort:
    """返回固定市场快照的离线数据端口。"""

    def __init__(self, snapshot: MarketSnapshot) -> None:
        self._snapshot = snapshot

    async def fetch_snapshot(self, instrument: str, as_of: datetime) -> MarketSnapshot:
        """模拟受控数据源的单次快照读取。"""
        assert instrument == "BTC-USDT-SWAP"
        assert as_of.tzinfo is UTC
        return self._snapshot


class FakeObservationWriter:
    """记录调用参数的离线 observation writer。"""

    def __init__(self) -> None:
        self.writes: list[dict[str, object]] = []

    async def get_or_create(self, **kwargs: object) -> object:
        """保留采集器写入，供行为断言使用。"""
        self.writes.append(kwargs)
        return object()

    async def write_snapshot(self, snapshot: MarketSnapshot) -> tuple[object, ...]:
        """按生产端口语义展开四组件，离线断言仍观察公开写入内容。"""
        assert snapshot.collection_slot_at is not None
        values = (
            ("PRICE", snapshot.price, "USDT", snapshot.price_observed_at),
            (
                "VOLUME_24H",
                snapshot.volume_24h,
                "CONTRACT",
                snapshot.volume_observed_at or snapshot.price_observed_at,
            ),
            (
                "OPEN_INTEREST",
                snapshot.open_interest,
                "CONTRACT",
                snapshot.open_interest_observed_at,
            ),
            ("FUNDING_RATE", snapshot.funding_rate, "RATE", snapshot.funding_observed_at),
        )
        for kind, numeric_value, unit, observed_at in values:
            await self.get_or_create(
                source="OKX",
                instrument=snapshot.instrument,
                observed_at=observed_at,
                collection_slot_at=snapshot.collection_slot_at,
                kind=kind,
                numeric_value=numeric_value,
                unit=unit,
                snapshot={"decimal_value": str(numeric_value)},
            )
        return tuple(object() for _ in values)

    async def write_gap(
        self,
        *,
        collected_at: datetime,
        category: str,
        details: dict[str, object],
    ) -> object:
        """记录独立 gap 事务的公开参数。"""
        return await self.get_or_create(
            source="OKX",
            instrument="BTC-USDT-SWAP",
            observed_at=collected_at,
            kind="COLLECTION_GAP",
            numeric_value=None,
            unit=None,
            snapshot={"category": category, **details},
        )


class FailingMarketDataPort:
    """模拟重试耗尽的受控公共数据源。"""

    async def fetch_snapshot(self, instrument: str, as_of: datetime) -> MarketSnapshot:
        """返回分类错误，验证 collector 的失败关闭边界。"""
        del instrument, as_of
        raise MarketDataError(
            "retry exhausted",
            category="OKX_RETRY_EXHAUSTED",
            endpoint="/api/v5/market/ticker",
        )


class InvalidEndpointMarketDataPort:
    """模拟违反 endpoint 类型契约的数据端口。"""

    def __init__(self, endpoint: object) -> None:
        self._endpoint = endpoint

    async def fetch_snapshot(self, instrument: str, as_of: datetime) -> MarketSnapshot:
        """抛出带非法 endpoint 类型的分类错误。"""
        del instrument, as_of
        error = MarketDataError("invalid endpoint", category="OKX_INVALID_ENDPOINT")
        error.endpoint = self._endpoint  # type: ignore[assignment]
        raise error


def _snapshot() -> MarketSnapshot:
    """创建时间偏差在阈值内的完整 OKX 原始快照。"""
    return MarketSnapshot(
        instrument="BTC-USDT-SWAP",
        price=Decimal("64234.5"),
        volume_24h=Decimal("123456.789"),
        open_interest=Decimal("2500000.125"),
        funding_rate=Decimal("0.00010000"),
        price_observed_at=AS_OF - timedelta(seconds=2),
        open_interest_observed_at=AS_OF - timedelta(seconds=1),
        funding_observed_at=AS_OF,
    )
