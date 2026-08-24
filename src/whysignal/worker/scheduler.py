"""APScheduler 五分钟触发器与可等待的应用关闭协调。"""

import asyncio
import logging
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Protocol

from apscheduler.schedulers.asyncio import AsyncIOScheduler  # type: ignore[import-untyped]
from apscheduler.triggers.cron import CronTrigger  # type: ignore[import-untyped]

from whysignal.worker.jobs import ObservationJobResult

logger = logging.getLogger(__name__)


class SchedulerStopped(RuntimeError):
    """调度器开始关闭后拒绝接收新任务。"""


class ObservationJobPort(Protocol):
    """调度器唯一需要的 observation job 公共接口。"""

    async def run(self, as_of: datetime) -> ObservationJobResult:
        """运行一个固定 UTC 截止时间的闭环。"""
        ...


class EvidenceFlusher(Protocol):
    """关闭阶段需要的唯一 Evidence Service 能力。"""

    def flush(self) -> None:
        """同步落盘待保存的证据状态。"""
        ...


class ObservationScheduler:
    """每五分钟调度一次闭环，并显式等待在途任务完成。"""

    def __init__(
        self,
        job: ObservationJobPort,
        evidence: EvidenceFlusher,
        *,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        """构造阶段不启动线程、数据库或网络连接。"""
        self._job = job
        self._evidence = evidence
        self._clock = clock or (lambda: datetime.now(UTC))
        self._scheduler = AsyncIOScheduler(timezone=UTC)
        self._active_tasks: set[asyncio.Task[object]] = set()
        self._accepting = True
        self._started = False
        self._closed = False

    def start(self) -> None:
        """注册 UTC 五分钟 cron 后启动；重复调用无副作用。"""
        if self._closed:
            raise SchedulerStopped("scheduler 已关闭")
        if self._started:
            return
        self._scheduler.add_job(
            self._scheduled_run,
            trigger=CronTrigger(minute="*/5", second=0, timezone=UTC),
            id="observe-market",
            replace_existing=True,
            coalesce=True,
            max_instances=1,
            misfire_grace_time=30,
        )
        self._scheduler.start()
        self._started = True

    async def run_once(self, as_of: datetime) -> ObservationJobResult:
        """运行并跟踪一次任务；shutdown 开始后立即拒绝新调用。"""
        if not self._accepting:
            raise SchedulerStopped("scheduler 正在关闭")
        task = asyncio.current_task()
        if task is None:  # pragma: no cover - coroutine 总在 asyncio Task 内运行
            raise RuntimeError("run_once 必须在 asyncio task 中运行")
        tracked = task  # 收窄泛型仅用于集合生命周期管理。
        self._active_tasks.add(tracked)
        try:
            return await self._job.run(as_of)
        finally:
            self._active_tasks.discard(tracked)

    async def shutdown(self) -> None:
        """停止接收新任务，等待当前 job，关闭 APScheduler 后 flush 证据。"""
        if self._closed:
            return
        self._accepting = False
        failures: list[BaseException] = []
        if self._started:
            for operation in (self._scheduler.pause, self._scheduler.remove_all_jobs):
                try:
                    operation()
                except BaseException as error:  # 清理阶段必须继续处理其他资源。
                    failures.append(error)
        current = asyncio.current_task()
        active = tuple(task for task in self._active_tasks if task is not current)
        if active:
            results = await asyncio.gather(*active, return_exceptions=True)
            failures.extend(
                result for result in results if isinstance(result, BaseException)
            )
        if self._started:
            try:
                self._scheduler.shutdown(wait=True)
            except BaseException as error:  # flush 仍必须执行。
                failures.append(error)
            self._started = False
        try:
            await asyncio.to_thread(self._evidence.flush)
        except BaseException as error:
            failures.append(error)
        self._closed = True
        if failures:
            raise failures[0]

    async def _scheduled_run(self) -> None:
        """把实际触发时刻规范到最近一个 UTC 五分钟槽。"""
        now = self._clock()
        if now.tzinfo is None or now.utcoffset() != UTC.utcoffset(now):
            logger.error("scheduler clock 不是 UTC，跳过本次 observation job")
            return
        as_of = now.replace(
            minute=now.minute - now.minute % 5,
            second=0,
            microsecond=0,
        )
        try:
            await self.run_once(as_of)
        except SchedulerStopped:
            logger.info("scheduler 已停止接收 observation job")
