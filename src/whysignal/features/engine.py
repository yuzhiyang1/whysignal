"""基于完整市场快照的纯函数指标计算。"""

from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal

from whysignal.features.models import FeatureResult, FeatureWindow
from whysignal.market.models import MarketSnapshot

PERCENT_QUANTUM = Decimal("0.0001")
"""百分比指标固定保留四位小数，使用半入舍入。"""


class FeatureCalculationError(ValueError):
    """指标输入不完整、不可信或不能生成有限确定性结果。"""


class FeatureEngine:
    """按固定版本公式从完整快照窗口计算指标，不读取或修改外部状态。"""

    def __init__(self, formula_version: str = "features.v1") -> None:
        """绑定公式版本，使相同输入和版本的输出可重复。"""
        if not formula_version.strip():
            raise ValueError("formula_version 不能为空")
        self._formula_version = formula_version

    def calculate(self, window: FeatureWindow, as_of: datetime) -> FeatureResult:
        """只使用截至 as_of 的完整窗口快照，缺口或不可信输入均失败关闭。"""
        _require_utc(as_of, "as_of")
        if as_of < window.window_end:
            raise FeatureCalculationError("WINDOW_INCOMPLETE: as_of 早于 window_end")

        snapshots = _validated_snapshots(window, as_of)
        first_snapshot = snapshots[0]
        latest_snapshot = snapshots[-1]
        first_price, first_oi, _ = _required_values(first_snapshot)
        latest_price, latest_oi, _ = _required_values(latest_snapshot)

        oi_change_pct = _percentage_change(latest_oi, first_oi, "open_interest")
        price_change_pct = _percentage_change(latest_price, first_price, "price")
        prices = tuple(_required_values(snapshot)[0] for snapshot in snapshots)
        realized_range_pct = _percentage_of_delta(
            max(prices) - min(prices),
            first_price,
            "price",
        )
        funding_rates = tuple(_required_values(snapshot)[2] for snapshot in snapshots)

        return FeatureResult(
            formula_version=self._formula_version,
            instrument=window.instrument,
            window_start=window.window_start,
            window_end=window.window_end,
            latest_observed_at=_observed_at(latest_snapshot),
            oi_change_pct=oi_change_pct,
            price_change_pct=price_change_pct,
            negative_funding_count=sum(rate < Decimal("0") for rate in funding_rates),
            funding_sample_count=len(funding_rates),
            realized_range_pct=realized_range_pct,
        )


def _validated_snapshots(window: FeatureWindow, as_of: datetime) -> tuple[MarketSnapshot, ...]:
    """验证快照完整、有限并覆盖窗口，拒绝任何未来数据或无法识别的缺口。"""
    snapshots = tuple(sorted(window.snapshots, key=_observed_at))
    if len(snapshots) < 2:
        raise FeatureCalculationError("WINDOW_INSUFFICIENT: 至少需要两条完整快照")
    observed_times = tuple(_observed_at(snapshot) for snapshot in snapshots)
    if any(observed_at > as_of for observed_at in observed_times):
        raise FeatureCalculationError("FUTURE_DATA: 快照晚于 as_of")
    if observed_times[0] != window.window_start or observed_times[-1] != window.window_end:
        raise FeatureCalculationError("WINDOW_INSUFFICIENT: 快照未覆盖完整窗口边界")
    for snapshot in snapshots:
        if snapshot.instrument != window.instrument:
            raise FeatureCalculationError("INSTRUMENT_MISMATCH: 快照标的不一致")
        if snapshot.missing_fields():
            raise FeatureCalculationError("MISSING_DATA: 快照不完整")
        values = _required_values(snapshot)
        volume_24h = snapshot.volume_24h
        if volume_24h is None:  # pragma: no cover - missing_fields 已在上方拒绝
            raise FeatureCalculationError("MISSING_DATA: 快照不完整")
        if not all(value.is_finite() for value in (*values, volume_24h)):
            raise FeatureCalculationError("NON_FINITE_DECIMAL: 快照包含 NaN 或 Infinity")
    return snapshots


def _required_values(snapshot: MarketSnapshot) -> tuple[Decimal, Decimal, Decimal]:
    """在完整性检查后收窄三个参与公式的 Decimal 值。"""
    if snapshot.price is None or snapshot.open_interest is None or snapshot.funding_rate is None:
        raise FeatureCalculationError("MISSING_DATA: 快照不完整")
    return snapshot.price, snapshot.open_interest, snapshot.funding_rate


def _percentage_change(latest: Decimal, first: Decimal, metric_name: str) -> Decimal:
    """按固定四位小数计算百分比，零分母和非有限中间结果均拒绝。"""
    return _percentage_of_delta(latest - first, first, metric_name)


def _percentage_of_delta(delta: Decimal, first: Decimal, metric_name: str) -> Decimal:
    """将显式增量换算为首值百分比，统一处理零分母与确定性量化。"""
    if first == Decimal("0"):
        raise FeatureCalculationError(f"ZERO_DENOMINATOR: {metric_name}")
    result = delta / first * Decimal("100")
    if not result.is_finite():
        raise FeatureCalculationError(f"NON_FINITE_RESULT: {metric_name}")
    return result.quantize(PERCENT_QUANTUM, rounding=ROUND_HALF_UP)


def _observed_at(snapshot: MarketSnapshot) -> datetime:
    """只有三个端点均已产生的时刻才能代表可使用的完整快照。"""
    return max(snapshot.timestamps())


def _require_utc(value: datetime, field_name: str) -> None:
    """历史回放和实时计算都必须显式使用 UTC。"""
    if value.tzinfo is None or value.utcoffset() != UTC.utcoffset(value):
        raise ValueError(f"{field_name} 必须使用 UTC aware datetime")
