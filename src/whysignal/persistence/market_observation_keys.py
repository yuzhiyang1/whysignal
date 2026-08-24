"""市场 observation 与采集缺口共用的稳定幂等键算法。"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256

_LEGACY_MISSING_CATEGORY = "__legacy_missing_category__"
GAP_ENDPOINT_NOT_APPLICABLE = "NOT_APPLICABLE"


@dataclass(frozen=True, slots=True)
class MarketObservationKeyDetails:
    """幂等键及历史 gap 为兼容旧数据所采用的缺失字段信息。"""

    key: str
    missing_gap_fields: tuple[str, ...] = ()


def normalize_gap_endpoint(endpoint: object) -> str:
    """规范缺省 endpoint；非空非字符串值属于契约错误，必须明确拒绝。"""
    if endpoint is None:
        return GAP_ENDPOINT_NOT_APPLICABLE
    if not isinstance(endpoint, str):
        raise ValueError("COLLECTION_GAP endpoint 必须是字符串、None 或缺省")
    if not endpoint.strip():
        return GAP_ENDPOINT_NOT_APPLICABLE
    return endpoint


def build_market_observation_key(
    *,
    source: str,
    instrument: str,
    observed_at: datetime,
    kind: str,
    snapshot: Mapping[str, object],
    collection_slot_at: datetime | None = None,
) -> MarketObservationKeyDetails:
    """按采集槽生成稳定键；旧调用缺槽时兼容使用 observed_at。"""
    effective_slot = collection_slot_at or observed_at
    parts = [source, instrument, effective_slot.isoformat(), kind]
    missing_gap_fields: list[str] = []
    if kind == "COLLECTION_GAP":
        category = snapshot.get("category")
        endpoint = snapshot.get("endpoint")
        if not isinstance(category, str) or not category.strip():
            category = _LEGACY_MISSING_CATEGORY
            missing_gap_fields.append("category")
        endpoint = normalize_gap_endpoint(endpoint)
        parts.extend((category, endpoint))
    return MarketObservationKeyDetails(
        key=sha256("|".join(parts).encode("utf-8")).hexdigest(),
        missing_gap_fields=tuple(missing_gap_fields),
    )
