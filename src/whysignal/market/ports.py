"""市场采集器依赖的窄端口定义。"""

from collections.abc import Mapping
from datetime import datetime
from decimal import Decimal
from typing import Protocol

from whysignal.evidence.models import JsonValue
from whysignal.market.models import MarketSnapshot


class MarketDataPort(Protocol):
    """从受控公共数据源读取单标的同周期行情。"""

    async def fetch_snapshot(self, instrument: str, as_of: datetime) -> MarketSnapshot:
        """读取指定采集时刻对应的完整原始快照，不作市场含义判断。"""


class MarketObservationWriter(Protocol):
    """以 Task 3 的市场观察仓储保存快照或采集缺口。"""

    async def get_or_create(
        self,
        *,
        source: str,
        instrument: str,
        observed_at: datetime,
        kind: str,
        collection_slot_at: datetime | None = None,
        numeric_value: Decimal | None = None,
        unit: str | None = None,
        snapshot: Mapping[str, JsonValue] | None = None,
    ) -> object:
        """按来源、标的、时间和类型幂等保存一条可审计观察。"""
