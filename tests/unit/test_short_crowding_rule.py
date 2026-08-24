"""空头拥挤候选规则的边界、可解释性与幂等测试。"""

from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from whysignal.features.engine import FeatureEngine
from whysignal.features.models import FeatureWindow
from whysignal.market.models import MarketSnapshot
from whysignal.rules.models import RuleCondition, ShortCrowdingConfig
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
        ("negative_funding", "7/7", ">=3 个末尾连续负样本", True),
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


def test_rule_accepts_three_trailing_negative_samples_after_earlier_positive_samples() -> None:
    """资金费率只要求末尾连续为负；较早正值不能错误压制当前连续状态。"""
    features = FeatureEngine().calculate(
        _window_with_funding(
            ("0.001", "0.001", "0.001", "0.001", "-0.001", "-0.001", "-0.001")
        ),
        AS_OF,
    )

    result = ShortCrowdingRule(_config()).evaluate(features, AS_OF)

    assert result.matched is True
    assert result.conditions[1] == RuleCondition(
        "negative_funding", "3/7", ">=3 个末尾连续负样本", True
    )


def test_rule_rejects_when_positive_funding_breaks_trailing_run_before_required_count() -> None:
    """无序负样本总数再多，末尾连续负样本不足阈值时仍必须失败关闭。"""
    features = FeatureEngine().calculate(
        _window_with_funding(
            ("-0.001", "-0.001", "-0.001", "-0.001", "0", "-0.001", "-0.001")
        ),
        AS_OF,
    )

    result = ShortCrowdingRule(_config()).evaluate(features, AS_OF)

    assert result.matched is False
    assert result.conditions[1] == RuleCondition(
        "negative_funding", "2/7", ">=3 个末尾连续负样本", False
    )


def test_rule_uses_oldest_latest_snapshot_component_for_staleness() -> None:
    """最新快照中 price 已陈旧 600 秒时，其他端点当前也不能掩盖该事实。"""
    snapshots = _window().snapshots
    stale_price = replace(snapshots[-1], price_observed_at=AS_OF - timedelta(seconds=600))
    features = FeatureEngine().calculate(
        FeatureWindow(AS_OF - timedelta(minutes=30), AS_OF, (*snapshots[:-1], stale_price)),
        AS_OF,
    )

    result = ShortCrowdingRule(_config()).evaluate(features, AS_OF)

    assert result.matched is False
    assert result.conditions[3] == RuleCondition(
        "staleness_seconds", Decimal("600"), Decimal("420"), False
    )


def test_feature_engine_rejects_unknown_formula_version() -> None:
    """v0.1 不能静默计算未登记公式版本，避免候选无法解释其公式语义。"""
    with pytest.raises(ValueError, match="features.v1"):
        FeatureEngine("features.v2")


def test_rule_rejects_forged_unknown_feature_version() -> None:
    """规则只能消费已支持的 features.v1，不能接受伪造的未知派生指标。"""
    features = replace(FeatureEngine().calculate(_window(), AS_OF), formula_version="features.v2")

    with pytest.raises(ValueError, match="features.v1"):
        ShortCrowdingRule(_config()).evaluate(features, AS_OF)


def test_rule_uses_same_idempotency_key_for_equivalent_zero_offset_utc_start() -> None:
    """等价 UTC 表示必须规范为同一 Z 起点，避免候选唯一键随 tzinfo 名称漂移。"""
    features = FeatureEngine().calculate(_window(), AS_OF)
    equivalent_start = features.window_start.replace(tzinfo=timezone(timedelta(0), "UTC+00"))
    equivalent_features = replace(features, window_start=equivalent_start)
    rule = ShortCrowdingRule(_config())

    assert rule.evaluate(features, AS_OF).idempotency_key == rule.evaluate(
        equivalent_features,
        AS_OF,
    ).idempotency_key


def test_rule_accepts_negative_price_change_without_recasting_it_as_price_rally() -> None:
    """价格下跌满足“未同步大涨”条件，必须保留其负百分比实际值。"""
    result = ShortCrowdingRule(_config()).evaluate(
        FeatureEngine().calculate(_window_with(latest_price="99"), AS_OF),
        AS_OF,
    )

    assert result.matched is True
    assert result.conditions[2] == RuleCondition(
        "price_change_pct", Decimal("-1.0000"), Decimal("1.0"), True
    )


@pytest.mark.parametrize("negative_count", [0, 2])
def test_feature_result_rejects_forged_inconsistent_trailing_funding_count(
    negative_count: int,
) -> None:
    """末尾连续负样本是负样本总数的子集；伪造反向计数必须在值对象边界失败。"""
    features = FeatureEngine().calculate(_window(), AS_OF)

    with pytest.raises(ValueError, match="funding.*范围"):
        replace(
            features,
            negative_funding_count=negative_count,
            trailing_negative_funding_count=3,
        )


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
                start + timedelta(minutes=5),
                price="100.2",
                open_interest="100.5",
                funding_rate="-0.001",
            ),
            _snapshot(
                start + timedelta(minutes=10),
                price="100.3",
                open_interest="101",
                funding_rate="-0.001",
            ),
            _snapshot(
                start + timedelta(minutes=15),
                price="100.5",
                open_interest="102",
                funding_rate="-0.002",
            ),
            _snapshot(
                start + timedelta(minutes=20),
                price="100.7",
                open_interest="102.5",
                funding_rate="-0.002",
            ),
            _snapshot(
                start + timedelta(minutes=25),
                price="100.8",
                open_interest="102.8",
                funding_rate="-0.003",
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
                start + timedelta(minutes=5),
                price="100.2",
                open_interest="100.5",
                funding_rate="-0.001",
            ),
            _snapshot(
                start + timedelta(minutes=10),
                price="100.3",
                open_interest="101",
                funding_rate="-0.001",
            ),
            _snapshot(
                start + timedelta(minutes=15),
                price="100.5",
                open_interest="102",
                funding_rate="-0.002",
            ),
            _snapshot(
                start + timedelta(minutes=20),
                price="100.7",
                open_interest="102.5",
                funding_rate="-0.002",
            ),
            _snapshot(
                start + timedelta(minutes=25),
                price="100.8",
                open_interest="102.8",
                funding_rate="-0.003",
            ),
            _snapshot(
                AS_OF,
                price=latest_price,
                open_interest="103",
                funding_rate=latest_funding_rate,
            ),
        ),
    )


def _window_with_funding(funding_rates: tuple[str, ...]) -> FeatureWindow:
    """构造完整五分钟槽窗口，以验证资金费率的末尾连续语义。"""
    snapshots = _window().snapshots
    return FeatureWindow(
        AS_OF - timedelta(minutes=30),
        AS_OF,
        tuple(
            replace(snapshot, funding_rate=Decimal(funding_rate))
            for snapshot, funding_rate in zip(snapshots, funding_rates)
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
        collection_slot_at=observed_at,
    )
