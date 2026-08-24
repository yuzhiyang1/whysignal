"""FastAPI 路由使用的显式依赖容器。"""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Protocol

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from whysignal.evidence.port import EvidencePort


class SchedulerLifecycle(Protocol):
    """应用工厂管理的最小调度器生命周期。"""

    def start(self) -> None:
        """开始接受定时任务。"""
        ...

    async def shutdown(self) -> None:
        """停止接收并等待在途任务完成。"""
        ...


@dataclass(slots=True)
class AppDependencies:
    """集中保存应用生命周期创建、测试可替换的依赖。"""

    session_factory: async_sessionmaker[AsyncSession]
    evidence_port: EvidencePort | None = None
    scheduler: SchedulerLifecycle | None = None
    close: Callable[[], Awaitable[None]] | None = None
