"""市场 observation 与采集缺口共用的稳定幂等键算法。"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256

_LEGACY_MISSING_CATEGORY = "__legacy_missing_category__"
_LEGACY_MISSING_ENDPOINT = "__legacy_missing_endpoint__"


@dataclass(frozen=True, slots=True)
class MarketObservationKeyDetails:
    """幂等键及历史 gap 为兼容旧数据所采用的缺失字段信息。"""

    key: str
    missing_gap_fields: tuple[str, ...] = ()


def build_market_observation_key(
    *,
    source: str,
    instrument: str,
    observed_at: datetime,
    kind: str,
    snapshot: Mapping[str, object],
) -> MarketObservationKeyDetails:
    """生成稳定 SHA-256 键；历史 gap 缺字段使用明确的固定兼容占位符。"""
    parts = [source, instrument, observed_at.isoformat(), kind]
    missing_gap_fields: list[str] = []
    if kind == "COLLECTION_GAP":
        category = snapshot.get("category")
        endpoint = snapshot.get("endpoint")
        if not isinstance(category, str) or not category.strip():
            category = _LEGACY_MISSING_CATEGORY
            missing_gap_fields.append("category")
        if not isinstance(endpoint, str) or not endpoint.strip():
            endpoint = _LEGACY_MISSING_ENDPOINT
            missing_gap_fields.append("endpoint")
        parts.extend((category, endpoint))
    return MarketObservationKeyDetails(
        key=sha256("|".join(parts).encode("utf-8")).hexdigest(),
        missing_gap_fields=tuple(missing_gap_fields),
    )
