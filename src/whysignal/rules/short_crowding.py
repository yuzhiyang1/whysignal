"""v0.1 唯一的空头拥挤候选观察规则。"""

from datetime import UTC, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from hashlib import sha256

from whysignal.features.models import FEATURE_FORMULA_VERSION, FeatureResult
from whysignal.market.models import SUPPORTED_INSTRUMENT
from whysignal.rules.models import (
    CandidateObservation,
    RuleCondition,
    ShortCrowdingConfig,
    ShortCrowdingResult,
)

_SECONDS_QUANTUM = Decimal("0.0001")
_CANDIDATE_SUMMARY = "空头拥挤候选观察事件，不构成投资建议。"


class ShortCrowdingRule:
    """仅以版本化指标和配置评估空头拥挤候选，不访问网络、数据库或 LLM。"""

    def __init__(self, config: ShortCrowdingConfig) -> None:
        """绑定不可变规则配置，保证后续评估不依赖隐式全局状态。"""
        self._config = config

    def evaluate(self, features: FeatureResult, as_of: datetime) -> ShortCrowdingResult:
        """输出四项可审计条件；只有同时通过才形成非预测性的候选观察事件。"""
        _require_utc(as_of, "as_of")
        _validate_feature_input(features, as_of, self._config)
        staleness_seconds = _staleness_seconds(
            as_of,
            features.latest_snapshot_oldest_component_at,
        )
        conditions = (
            RuleCondition(
                name="oi_change_pct",
                actual=features.oi_change_pct,
                threshold=self._config.min_oi_change_pct,
                passed=features.oi_change_pct >= self._config.min_oi_change_pct,
            ),
            RuleCondition(
                name="negative_funding",
                actual=(
                    f"{features.trailing_negative_funding_count}/{features.funding_sample_count}"
                ),
                threshold=f">={self._config.required_negative_funding_samples} 个末尾连续负样本",
                passed=(
                    features.trailing_negative_funding_count
                    >= self._config.required_negative_funding_samples
                ),
            ),
            RuleCondition(
                name="price_change_pct",
                actual=features.price_change_pct,
                threshold=self._config.max_price_change_pct,
                passed=features.price_change_pct <= self._config.max_price_change_pct,
            ),
            RuleCondition(
                name="staleness_seconds",
                actual=staleness_seconds,
                threshold=Decimal(self._config.max_staleness_seconds),
                passed=(
                    staleness_seconds >= Decimal("0")
                    and staleness_seconds <= Decimal(self._config.max_staleness_seconds)
                ),
            ),
        )
        idempotency_key = _idempotency_key(
            features.instrument,
            self._config.version,
            features.window_start,
        )
        matched = all(condition.passed for condition in conditions)
        candidate = (
            CandidateObservation(
                instrument=features.instrument,
                rule_version=self._config.version,
                window_start=features.window_start,
                window_end=features.window_end,
                summary=_CANDIDATE_SUMMARY,
                idempotency_key=idempotency_key,
            )
            if matched
            else None
        )
        return ShortCrowdingResult(
            rule_version=self._config.version,
            validation_status=self._config.validation_status,
            instrument=features.instrument,
            window_start=features.window_start,
            window_end=features.window_end,
            idempotency_key=idempotency_key,
            matched=matched,
            conditions=conditions,
            candidate=candidate,
        )


def _validate_feature_input(
    features: FeatureResult,
    as_of: datetime,
    config: ShortCrowdingConfig,
) -> None:
    """阻止伪造、未来、非有限或配置窗口不匹配的派生指标进入规则判断。"""
    if features.instrument != SUPPORTED_INSTRUMENT:
        raise ValueError("WhySignal v0.1 只支持 BTC-USDT-SWAP")
    if features.formula_version != FEATURE_FORMULA_VERSION:
        raise ValueError("WhySignal v0.1 只支持 features.v1")
    expected_window = timedelta(minutes=config.window_minutes)
    if features.window_end - features.window_start != expected_window:
        raise ValueError("特征窗口长度与规则配置不一致")
    if features.latest_snapshot_latest_component_at > as_of:
        raise ValueError("特征包含晚于 as_of 的未来数据")
    if features.funding_sample_count <= 0:
        raise ValueError("特征必须包含资金费率样本")
    if features.negative_funding_count < 0 or (
        features.negative_funding_count > features.funding_sample_count
    ):
        raise ValueError("negative_funding_count 超出样本范围")
    if not 0 <= features.trailing_negative_funding_count <= features.negative_funding_count:
        raise ValueError("trailing_negative_funding_count 超出一致性范围")
    for field_name, value in (
        ("oi_change_pct", features.oi_change_pct),
        ("price_change_pct", features.price_change_pct),
        ("realized_range_pct", features.realized_range_pct),
    ):
        if not value.is_finite():
            raise ValueError(f"{field_name} 必须是有限 Decimal")


def _staleness_seconds(as_of: datetime, latest_observed_at: datetime) -> Decimal:
    """将 UTC 时间差固定量化为四位小数，防止浮点时间差影响阈值边界。"""
    seconds = Decimal(str((as_of - latest_observed_at).total_seconds()))
    return seconds.quantize(_SECONDS_QUANTUM, rounding=ROUND_HALF_UP)


def _idempotency_key(instrument: str, rule_version: str, window_start: datetime) -> str:
    """以唯一标的、规则版本和规范 UTC 窗口起点生成候选观察事件键。"""
    window_start_utc = window_start.astimezone(UTC).isoformat().replace("+00:00", "Z")
    raw_key = "|".join((instrument, rule_version, window_start_utc))
    return sha256(raw_key.encode("utf-8")).hexdigest()


def _require_utc(value: datetime, field_name: str) -> None:
    """拒绝没有明确 UTC 语义的回放时刻。"""
    if value.tzinfo is None or value.utcoffset() != UTC.utcoffset(value):
        raise ValueError(f"{field_name} 必须使用 UTC aware datetime")
