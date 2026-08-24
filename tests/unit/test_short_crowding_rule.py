"""空头拥挤候选规则的边界、可解释性与幂等测试。"""

from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from whysignal.features.engine import FeatureEngine
from whysignal.features.models import FeatureWindow
from whysignal.market.models import MarketSnapshot
from whysignal.rules.models import ShortCrowdingConfig
from whysignal.rules.short_crowding import ShortCrowdingRule

AS_OF = datetime(2026, 8, 24, 10, 30, tzinfo=UTC)


def test_rule_emits_candidate_only_when_four_auditable_conditions_all_pass() -> None:
    """等于阈值的完整负资金费率窗口应产生候选观察事件，而不是预测或建议。"""
    features = FeatureEngine().calculate(_window(), AS_OF)
    result = ShortCrowdingRule(_config()).evaluate(features, AS_OF)

    assert result.matched is True
    assert result.validation_status == "UNVALIDATED_DEMO_DEFAULT"
    assert result.candidate is not None
    assert result.candidate.summary == "空头拥挤候选观察事件，不构成投资建议。"
    assert result.idempotency_key == (
        "b940ce2bcadcba41ab680b989c696a230119b3e6ce8dceec3e2be05f68c54038"
    )
    actual_conditions = [
        (condition.name, condition.actual, condition.threshold, condition.passed)
        for condition in result.conditions
    ]
    assert actual_conditions == [
        ("oi_change_pct", Decimal("3.0000"), Decimal("3.0"), True),
        ("negative_funding", "3/3", ">=3 且全部为负", True),
        ("price_change_pct", Decimal("1.0000"), Decimal("1.0"), True),
        ("staleness_seconds", Decimal("0"), Decimal("420"), True),
    ]


@pytest.mark.parametrize(
    ("window", "as_of", "failed_condition"),
    [
        (
            lambda: _window_with(latest_funding_rate="0"),
            AS_OF,
            "negative_funding",
        ),
        (
            lambda: _window_with(latest_price="101.01"),
            AS_OF,
            "price_change_pct",
        ),
        (
            lambda: _window(),
            AS_OF + timedelta(seconds=421),
            "staleness_seconds",
        ),
    ],
)
def test_rule_fails_closed_when_any_single_condition_fails(
    window: Callable[[], FeatureWindow],
    as_of: datetime,
    failed_condition: str,
) -> None:
    """正 funding、价格越界或陈旧数据均不得生成候选，且失败原因必须可定位。"""
    features = FeatureEngine().calculate(window(), AS_OF)
    result = ShortCrowdingRule(_config()).evaluate(features, as_of)

    assert result.matched is False
    assert result.candidate is None
    assert next(item for item in result.conditions if item.name == failed_condition).passed is False


def test_rule_is_deterministic_for_same_feature_config_and_as_of() -> None:
    """规则仅依赖不可变输入；重复调用不可生成不同候选键或不同条件结果。"""
    rule = ShortCrowdingRule(_config())
    features = FeatureEngine().calculate(_window(), AS_OF)

    assert rule.evaluate(features, AS_OF) == rule.evaluate(features, AS_OF)


def _config() -> ShortCrowdingConfig:
    """构造 v0.1 唯一规则的未验证演示配置。"""
    return ShortCrowdingConfig(
        version="short_crowding.v1",
        validation_status="UNVALIDATED_DEMO_DEFAULT",
        window_minutes=30,
        min_oi_change_pct=Decimal("3.0"),
        max_price_change_pct=Decimal("1.0"),
        required_negative_funding_samples=3,
        max_staleness_seconds=420,
    )


def _window() -> FeatureWindow:
    """构造 OI 与价格均等于阈值且资金费率连续为负的完整窗口。"""
    start = AS_OF - timedelta(minutes=30)
    return FeatureWindow(
        window_start=start,
        window_end=AS_OF,
        snapshots=(
            _snapshot(start, price="100", open_interest="100", funding_rate="-0.001"),
            _snapshot(
                start + timedelta(minutes=15),
                price="100.5",
                open_interest="102",
                funding_rate="-0.002",
            ),
            _snapshot(AS_OF, price="101", open_interest="103", funding_rate="-0.003"),
        ),
    )


def _window_with(
    *, latest_price: str = "101", latest_funding_rate: str = "-0.003"
) -> FeatureWindow:
    """按单一边界变量构造窗口，确保失败测试只改变一个规则条件。"""
    start = AS_OF - timedelta(minutes=30)
    return FeatureWindow(
        window_start=start,
        window_end=AS_OF,
        snapshots=(
            _snapshot(start, price="100", open_interest="100", funding_rate="-0.001"),
            _snapshot(
                start + timedelta(minutes=15),
                price="100.5",
                open_interest="102",
                funding_rate="-0.002",
            ),
            _snapshot(
                AS_OF,
                price=latest_price,
                open_interest="103",
                funding_rate=latest_funding_rate,
            ),
        ),
    )


def _snapshot(
    observed_at: datetime,
    *,
    price: str,
    open_interest: str,
    funding_rate: str,
) -> MarketSnapshot:
    """创建同刻、完整、UTC 的市场快照。"""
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
