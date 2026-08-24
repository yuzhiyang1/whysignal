"""市场采集器的完整性、时效性和失败关闭行为测试。"""

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from whysignal.market.collector import MarketCollectionFailed, MarketCollector
from whysignal.market.models import MarketDataError, MarketSnapshot

AS_OF = datetime(2026, 8, 24, 10, 0, 2, tzinfo=UTC)


@pytest.mark.asyncio
async def test_collect_persists_complete_snapshot_idempotently() -> None:
    """完整且新鲜的三端点数据应保存为四条原始市场观察并返回快照。"""
    writer = FakeObservationWriter()
    collector = MarketCollector(FakeMarketDataPort(_snapshot()), writer)

    result = await collector.collect(AS_OF)

    assert result == _snapshot()
    assert [(item["kind"], item["numeric_value"]) for item in writer.writes] == [
        ("PRICE", 64234.5),
        ("VOLUME_24H", 123456.789),
        ("OPEN_INTEREST", 2500000.125),
        ("FUNDING_RATE", 0.0001),
    ]
    assert all(item["source"] == "OKX" for item in writer.writes)


@pytest.mark.asyncio
async def test_collect_missing_metric_fails_closed_and_records_gap() -> None:
    """任一指标缺失时不可返回部分或旧快照，必须写入可审计缺口。"""
    writer = FakeObservationWriter()
    incomplete = replace(_snapshot(), funding_rate=None)
    collector = MarketCollector(FakeMarketDataPort(incomplete), writer)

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
            "snapshot": {"category": "MISSING_FIELDS", "missing_fields": ["funding_rate"]},
        }
    ]


@pytest.mark.asyncio
async def test_collect_stale_data_fails_closed_and_records_gap() -> None:
    """超出最大陈旧阈值的数据不能伪装为本周期市场观察。"""
    writer = FakeObservationWriter()
    stale = replace(_snapshot(), funding_observed_at=AS_OF - timedelta(seconds=61))
    collector = MarketCollector(
        FakeMarketDataPort(stale), writer, max_staleness_seconds=60, max_timestamp_skew_seconds=60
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
    collector = MarketCollector(FakeMarketDataPort(skewed), writer, max_timestamp_skew_seconds=5)

    with pytest.raises(MarketCollectionFailed, match="TIMESTAMP_SKEW"):
        await collector.collect(AS_OF)

    assert writer.writes[0]["snapshot"]["category"] == "TIMESTAMP_SKEW"


@pytest.mark.asyncio
async def test_collect_source_error_records_gap_and_does_not_return_snapshot() -> None:
    """请求重试耗尽后，采集器应留下 gap 审计而非交给下游规则一个旧快照。"""
    writer = FakeObservationWriter()
    collector = MarketCollector(FailingMarketDataPort(), writer)

    with pytest.raises(MarketCollectionFailed, match="OKX_RETRY_EXHAUSTED"):
        await collector.collect(AS_OF)

    assert writer.writes[0]["kind"] == "COLLECTION_GAP"
    assert writer.writes[0]["snapshot"] == {
        "category": "OKX_RETRY_EXHAUSTED",
        "reason": "retry exhausted",
        "endpoint": "/api/v5/market/ticker",
    }


class FakeMarketDataPort:
    """返回固定市场快照的离线数据端口。"""

    def __init__(self, snapshot: MarketSnapshot) -> None:
        self._snapshot = snapshot

    async def fetch_snapshot(self, instrument: str, as_of: datetime) -> MarketSnapshot:
        """模拟受控数据源的单次快照读取。"""
        assert instrument == "BTC-USDT-SWAP"
        assert as_of == AS_OF
        return self._snapshot


class FakeObservationWriter:
    """记录调用参数的离线 observation writer。"""

    def __init__(self) -> None:
        self.writes: list[dict[str, object]] = []

    async def get_or_create(self, **kwargs: object) -> object:
        """保留采集器写入，供行为断言使用。"""
        self.writes.append(kwargs)
        return object()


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
