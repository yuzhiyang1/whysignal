"""市场采集器依赖的窄端口定义。"""

from collections.abc import Mapping
from datetime import datetime
from typing import Protocol

from whysignal.evidence.models import JsonValue
from whysignal.market.models import MarketSnapshot


class MarketDataPort(Protocol):
    """从受控公共数据源读取单标的同周期行情。"""

    async def fetch_snapshot(self, instrument: str, as_of: datetime) -> MarketSnapshot:
        """读取指定采集时刻对应的完整原始快照，不作市场含义判断。"""


class MarketObservationWriter(Protocol):
    """以一个原子事务保存完整快照，并以独立事务保存采集缺口。"""

    async def write_snapshot(self, snapshot: MarketSnapshot) -> tuple[object, ...]:
        """同一 PostgreSQL 事务内以零或四行提交完整原子快照。"""
        ...

    async def write_gap(
        self,
        *,
        collected_at: datetime,
        category: str,
        details: Mapping[str, JsonValue],
    ) -> object:
        """在独立恢复事务中保存失败事实，不能复用已回滚的 snapshot 会话。"""
        ...
