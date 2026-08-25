"""版本化指标引擎的可重复计算与失败关闭测试。"""

from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from whysignal.features.engine import FeatureCalculationError, FeatureEngine
from whysignal.features.models import FeatureWindow
from whysignal.market.models import MarketSnapshot

AS_OF = datetime(2026, 8, 24, 10, 30, tzinfo=UTC)


def test_calculate_returns_quantized_versioned_metrics_from_complete_utc_snapshots() -> None:
    """相同完整快照与公式版本必须产出固定的四项指标。"""
    result = FeatureEngine().calculate(_window(), AS_OF)

    assert result.formula_version == "features.v1"
    assert result.oi_change_pct == Decimal("3.3333")
    assert result.price_change_pct == Decimal("0.7500")
    assert result.negative_funding_count == 7
    assert result.funding_sample_count == 7
    assert result.realized_range_pct == Decimal("1.5000")
    assert result.window_start == AS_OF - timedelta(minutes=30)
    assert result.window_end == AS_OF


@pytest.mark.parametrize(
    ("changed", "message"),
    [
        (
            lambda window: FeatureWindow(
                window.window_start,
                window.window_end,
                window.snapshots[:1],
            ),
            "WINDOW_INSUFFICIENT",
        ),
        (
            lambda window: FeatureWindow(
                window.window_start,
                window.window_end,
                (
                    window.snapshots[0],
                    _snapshot(
                        AS_OF + timedelta(seconds=1),
                        price="101",
                        open_interest="310",
                        funding_rate="-0.003",
                    ),
                ),
            ),
            "FUTURE_DATA",
        ),
        (
            lambda window: FeatureWindow(
                window.window_start,
                window.window_end,
                (
                    replace(window.snapshots[0], open_interest=Decimal("0")),
                    *window.snapshots[1:],
                ),
            ),
            "ZERO_DENOMINATOR",
        ),
        (
            lambda window: FeatureWindow(
                window.window_start,
                window.window_end,
                (
                    replace(window.snapshots[0], price=Decimal("NaN")),
                    *window.snapshots[1:],
                ),
            ),
            "NON_FINITE_DECIMAL",
        ),
        (
            lambda window: FeatureWindow(
                window.window_start,
                window.window_end,
                (
                    replace(window.snapshots[0], price=Decimal("Infinity")),
                    *window.snapshots[1:],
                ),
            ),
            "NON_FINITE_DECIMAL",
        ),
    ],
)
def test_calculate_fails_closed_for_insufficient_future_zero_or_non_finite_inputs(
    changed: Callable[[FeatureWindow], FeatureWindow],
    message: str,
) -> None:
    """窗口不足、未来数据、零分母与 NaN 均不得进入公式或规则层。"""
    with pytest.raises(FeatureCalculationError, match=message):
        FeatureEngine().calculate(changed(_window()), AS_OF)


def test_calculate_rejects_gap_snapshot_instead_of_using_partial_metric_history() -> None:
    """任何一个资金费率缺失都代表窗口存在缺口，不能用剩余指标产生特征。"""
    start = AS_OF - timedelta(minutes=30)
    snapshots = _window().snapshots
    window = FeatureWindow(start, AS_OF, (replace(snapshots[0], funding_rate=None), *snapshots[1:]))

    with pytest.raises(FeatureCalculationError, match="MISSING_DATA"):
        FeatureEngine().calculate(window, AS_OF)


def test_calculate_realized_range_uses_window_minimum_not_only_first_price() -> None:
    """区间最低价晚于窗口起点出现时，仍必须按 max_price - min_price 计算。"""
    start = AS_OF - timedelta(minutes=30)
    snapshots = _window().snapshots
    prices = ("100", "100", "100", "99", "100", "100", "101")
    window = FeatureWindow(
        window_start=start,
        window_end=AS_OF,
        snapshots=tuple(
            replace(snapshot, price=Decimal(price)) for snapshot, price in zip(snapshots, prices)
        ),
    )

    assert FeatureEngine().calculate(window, AS_OF).realized_range_pct == Decimal("2.0000")


def test_calculate_rejects_window_missing_explicit_five_minute_collection_slots() -> None:
    """首尾齐全仍不足以证明窗口完整；每个五分钟 collection slot 都必须存在。"""
    incomplete_window = FeatureWindow(
        AS_OF - timedelta(minutes=30),
        AS_OF,
        _window().snapshots[::3],
    )
    with pytest.raises(FeatureCalculationError, match="WINDOW_SLOT_GAP"):
        FeatureEngine().calculate(incomplete_window, AS_OF)


def test_calculate_rejects_duplicate_collection_slot_even_when_snapshot_count_matches() -> None:
    """重复槽不能伪装为完整窗口；每个预期 collection slot 只能有一条快照。"""
    snapshots = _window().snapshots
    duplicated = replace(snapshots[1], collection_slot_at=snapshots[0].collection_slot_at)
    duplicate_window = (snapshots[0], duplicated, *snapshots[2:])
    window = FeatureWindow(AS_OF - timedelta(minutes=30), AS_OF, duplicate_window)

    with pytest.raises(FeatureCalculationError, match="WINDOW_SLOT_DUPLICATE"):
        FeatureEngine().calculate(window, AS_OF)


def test_calculate_uses_collection_slot_despite_component_timestamp_jitter() -> None:
    """端点毫秒抖动不应破坏五分钟槽完整性，但必须保留其最早和最晚组件时间。"""
    snapshots = _window().snapshots
    latest = replace(
        snapshots[-1],
        price_observed_at=AS_OF - timedelta(seconds=2),
        open_interest_observed_at=AS_OF - timedelta(seconds=1),
    )
    result = FeatureEngine().calculate(
        FeatureWindow(AS_OF - timedelta(minutes=30), AS_OF, (*snapshots[:-1], latest)),
        AS_OF,
    )

    assert result.latest_snapshot_oldest_component_at == AS_OF - timedelta(seconds=2)
    assert result.latest_snapshot_latest_component_at == AS_OF


def test_calculate_sorts_a_copy_without_mutating_original_snapshot_tuple() -> None:
    """乱序输入可按 collection slot 计算，但纯函数不得重排调用方持有的元组。"""
    original = tuple(reversed(_window().snapshots))
    window = FeatureWindow(AS_OF - timedelta(minutes=30), AS_OF, original)

    assert FeatureEngine().calculate(window, AS_OF).oi_change_pct == Decimal("3.3333")
    assert window.snapshots is original
    assert window.snapshots == original


@pytest.mark.parametrize(
    "component_field",
    ["price_observed_at", "open_interest_observed_at", "funding_observed_at"],
)
def test_calculate_rejects_future_component_in_historical_collection_slot(
    component_field: str,
) -> None:
    """合法历史 slot 内任一端点晚于 as_of 时，不能以 slot 时间掩盖未来数据。"""
    snapshots = _window().snapshots
    future_component_snapshot = replace(
        snapshots[3],
        **{component_field: AS_OF + timedelta(seconds=1)},
    )
    window = FeatureWindow(
        AS_OF - timedelta(minutes=30),
        AS_OF,
        (*snapshots[:3], future_component_snapshot, *snapshots[4:]),
    )

    with pytest.raises(FeatureCalculationError, match="FUTURE_COMPONENT_DATA"):
        FeatureEngine().calculate(window, AS_OF)


def _window() -> FeatureWindow:
    """构造覆盖完整三十分钟窗口的三条有效市场快照。"""
    start = AS_OF - timedelta(minutes=30)
    return FeatureWindow(
        window_start=start,
        window_end=AS_OF,
        snapshots=(
            _snapshot(start, price="100", open_interest="300", funding_rate="-0.001"),
            _snapshot(
                start + timedelta(minutes=5),
                price="100.75",
                open_interest="302",
                funding_rate="-0.001",
            ),
            _snapshot(
                start + timedelta(minutes=10),
                price="101.25",
                open_interest="304",
                funding_rate="-0.001",
            ),
            _snapshot(
                start + timedelta(minutes=15),
                price="101.5",
                open_interest="306",
                funding_rate="-0.002",
            ),
            _snapshot(
                start + timedelta(minutes=20),
                price="101.0",
                open_interest="307",
                funding_rate="-0.002",
            ),
            _snapshot(
                start + timedelta(minutes=25),
                price="100.8",
                open_interest="309",
                funding_rate="-0.003",
            ),
            _snapshot(AS_OF, price="100.75", open_interest="310", funding_rate="-0.003"),
        ),
    )


def _snapshot(
    observed_at: datetime,
    *,
    price: str,
    open_interest: str,
    funding_rate: str,
) -> MarketSnapshot:
    """创建三个端点同刻返回的完整快照，便于手算断言。"""
    return MarketSnapshot(
        instrument="BTC-USDT-SWAP",
        price=Decimal(price),
        volume_24h=Decimal("1000"),
        open_interest=Decimal(open_interest),
        funding_rate=Decimal(funding_rate),
        price_observed_at=observed_at,
        open_interest_observed_at=observed_at,
        funding_observed_at=observed_at,
        collection_slot_at=observed_at,
    )
