"""版本化指标引擎的可重复计算与失败关闭测试。"""

from collections.abc import Callable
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
    assert result.negative_funding_count == 3
    assert result.funding_sample_count == 3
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
                    _snapshot(
                        window.window_start,
                        price="100",
                        open_interest="0",
                        funding_rate="-0.001",
                    ),
                    window.snapshots[-1],
                ),
            ),
            "ZERO_DENOMINATOR",
        ),
        (
            lambda window: FeatureWindow(
                window.window_start,
                window.window_end,
                (
                    _snapshot(
                        window.window_start,
                        price="NaN",
                        open_interest="300",
                        funding_rate="-0.001",
                    ),
                    window.snapshots[-1],
                ),
            ),
            "NON_FINITE_DECIMAL",
        ),
        (
            lambda window: FeatureWindow(
                window.window_start,
                window.window_end,
                (
                    _snapshot(
                        window.window_start,
                        price="Infinity",
                        open_interest="300",
                        funding_rate="-0.001",
                    ),
                    window.snapshots[-1],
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
    incomplete = MarketSnapshot(
        instrument="BTC-USDT-SWAP",
        price=Decimal("100"),
        volume_24h=Decimal("1000"),
        open_interest=Decimal("300"),
        funding_rate=None,
        price_observed_at=start,
        open_interest_observed_at=start,
        funding_observed_at=start,
    )
    window = FeatureWindow(start, AS_OF, (incomplete, _window().snapshots[-1]))

    with pytest.raises(FeatureCalculationError, match="MISSING_DATA"):
        FeatureEngine().calculate(window, AS_OF)


def test_calculate_realized_range_uses_window_minimum_not_only_first_price() -> None:
    """区间最低价晚于窗口起点出现时，仍必须按 max_price - min_price 计算。"""
    start = AS_OF - timedelta(minutes=30)
    window = FeatureWindow(
        window_start=start,
        window_end=AS_OF,
        snapshots=(
            _snapshot(start, price="100", open_interest="300", funding_rate="-0.001"),
            _snapshot(
                start + timedelta(minutes=15),
                price="99",
                open_interest="305",
                funding_rate="-0.002",
            ),
            _snapshot(AS_OF, price="101", open_interest="310", funding_rate="-0.003"),
        ),
    )

    assert FeatureEngine().calculate(window, AS_OF).realized_range_pct == Decimal("2.0000")


def _window() -> FeatureWindow:
    """构造覆盖完整三十分钟窗口的三条有效市场快照。"""
    start = AS_OF - timedelta(minutes=30)
    return FeatureWindow(
        window_start=start,
        window_end=AS_OF,
        snapshots=(
            _snapshot(start, price="100", open_interest="300", funding_rate="-0.001"),
            _snapshot(
                start + timedelta(minutes=15),
                price="101.5",
                open_interest="306",
                funding_rate="-0.002",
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
    )
