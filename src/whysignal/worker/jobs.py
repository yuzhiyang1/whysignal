"""五分钟观察闭环及 PostgreSQL 跨实例 advisory lock。"""

import asyncio
import logging
from collections import defaultdict
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Literal, cast
from uuid import UUID

from pydantic import BaseModel, ConfigDict
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from whysignal.evidence.models import JsonValue
from whysignal.evidence.post_decision import PostDecisionEvidenceService
from whysignal.features.engine import FeatureEngine
from whysignal.features.models import FeatureWindow
from whysignal.market.collector import MarketCollector
from whysignal.market.models import MarketSnapshot
from whysignal.notifications.service import NotificationService
from whysignal.persistence.models import MarketObservationRecord
from whysignal.persistence.repositories import (
    MarketObservationRepository,
)
from whysignal.replay.service import EvaluationService
from whysignal.rules.models import ShortCrowdingConfig
from whysignal.rules.short_crowding import ShortCrowdingRule
from whysignal.signals.models import SignalStatus
from whysignal.signals.service import SignalInvestigationService

logger = logging.getLogger(__name__)

# 进程和版本无关的正 64-bit 锁号；所有 WhySignal 实例必须使用同一个值。
OBSERVATION_JOB_LOCK_KEY = 0x575359474E414C


class ObservationJobResult(BaseModel):
    """一次调度运行的安全摘要。"""

    model_config = ConfigDict(extra="forbid", frozen=True)

    status: Literal["COMPLETED", "FAILED", "SKIPPED_LOCKED"]
    as_of: datetime
    stage: str
    signal_id: UUID | None = None
    notification_status: str | None = None
    error_type: str | None = None


class TransactionalMarketObservationWriter:
    """让 collector 的四组件快照以单一短事务零或四提交。"""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        fault_injector: Callable[[int, str], None] | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._fault_injector = fault_injector or (lambda index, phase: None)

    async def write_snapshot(self, snapshot: MarketSnapshot) -> tuple[object, ...]:
        """在同一事务按固定顺序写四行；任一 insert/commit 失败由 PG 全量回滚。"""
        collection_slot_at = snapshot.collection_slot_at
        if collection_slot_at is None:
            raise ValueError("原子市场快照缺少 collection_slot_at")
        values = (
            ("PRICE", snapshot.price, "USDT", snapshot.price_observed_at),
            (
                "VOLUME_24H",
                snapshot.volume_24h,
                "CONTRACT",
                snapshot.volume_observed_at or snapshot.price_observed_at,
            ),
            (
                "OPEN_INTEREST",
                snapshot.open_interest,
                "CONTRACT",
                snapshot.open_interest_observed_at,
            ),
            ("FUNDING_RATE", snapshot.funding_rate, "RATE", snapshot.funding_observed_at),
        )
        if any(value is None for _, value, _, _ in values):
            raise ValueError("原子市场快照四组件不能为空")
        records: list[object] = []
        async with self._session_factory() as session, session.begin():
            repository = MarketObservationRepository(session)
            for index, (kind, numeric_value, unit, observed_at) in enumerate(values, 1):
                record = await repository.get_or_create(
                    source="OKX",
                    instrument=snapshot.instrument,
                    observed_at=observed_at,
                    kind=kind,
                    collection_slot_at=collection_slot_at,
                    numeric_value=cast(Decimal, numeric_value),
                    unit=unit,
                    snapshot={"decimal_value": str(numeric_value)},
                )
                records.append(record)
                self._fault_injector(index, "AFTER_INSERT")
            self._fault_injector(4, "BEFORE_COMMIT")
        return tuple(records)

    async def write_gap(
        self,
        *,
        collected_at: datetime,
        category: str,
        details: Mapping[str, JsonValue],
    ) -> object:
        """新开短事务保存 gap，确保永不提交失败 snapshot 的旧会话。"""
        snapshot = details
        async with self._session_factory() as session, session.begin():
            return await MarketObservationRepository(session).get_or_create(
                source="OKX",
                instrument="BTC-USDT-SWAP",
                observed_at=collected_at,
                kind="COLLECTION_GAP",
                numeric_value=None,
                unit=None,
                snapshot={"category": category, **dict(snapshot)},
            )


class PostgresAdvisoryLock:
    """在一个专用数据库会话上持有跨实例 session advisory lock。"""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        key: int = OBSERVATION_JOB_LOCK_KEY,
    ) -> None:
        self._session_factory = session_factory
        self._key = key
        self._session: AsyncSession | None = None

    async def acquire(self) -> bool:
        """非阻塞获取锁；失败时立即释放数据库连接。"""
        if self._session is not None:
            raise RuntimeError("advisory lock 实例不可重复 acquire")
        session = self._session_factory()
        try:
            acquired = bool(
                await session.scalar(
                    text("SELECT pg_try_advisory_lock(:lock_key)"),
                    {"lock_key": self._key},
                )
            )
            if not acquired:
                await session.close()
                return False
        except BaseException:
            # scalar 可能已经在 PG 获锁、但 cancellation 发生在结果交回之前。
            try:
                await _finish_lock_cleanup(session, self._key, unlock=True)
            except BaseException as cleanup_error:
                logger.error(
                    "advisory lock acquire 补偿清理失败 error_type=%s",
                    type(cleanup_error).__name__,
                )
            raise
        # 只有完整取得 True 后才把 session 所有权转移给 lock 实例。
        self._session = session
        return True

    async def release(self) -> None:
        """在同一连接释放锁；连接关闭仍作为故障时的最终保险。"""
        session = self._session
        self._session = None
        if session is None:
            return
        await _finish_lock_cleanup(session, self._key, unlock=True)


async def _finish_lock_cleanup(
    session: AsyncSession, key: int, *, unlock: bool
) -> None:
    """shield unlock/close，并保证 unlock 异常也不会跳过 session.close。"""

    async def cleanup() -> None:
        try:
            if unlock:
                await session.scalar(
                    text("SELECT pg_advisory_unlock(:lock_key)"),
                    {"lock_key": key},
                )
        finally:
            await session.close()

    cleanup_task = asyncio.create_task(cleanup())
    cancelled = False
    while not cleanup_task.done():
        try:
            await asyncio.shield(cleanup_task)
        except asyncio.CancelledError:
            # 清理完成后由调用方继续传播原 cancellation。
            cancelled = True
            continue
    await cleanup_task
    if cancelled:
        raise asyncio.CancelledError


class ObservationJob:
    """按采集、特征、规则、调查、通知顺序执行唯一 BTC 闭环。"""

    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        collector: MarketCollector,
        feature_engine: FeatureEngine,
        rule_config: ShortCrowdingConfig,
        investigation_service: SignalInvestigationService,
        notification_service: NotificationService,
        evaluation_service: EvaluationService | None = None,
        post_decision_service: PostDecisionEvidenceService | None = None,
    ) -> None:
        """注入全部端口，构造阶段不访问数据库或网络。"""
        self._session_factory = session_factory
        self._collector = collector
        self._feature_engine = feature_engine
        self._rule_config = rule_config
        self._rule = ShortCrowdingRule(rule_config)
        self._investigation = investigation_service
        self._notification = notification_service
        self._evaluation = evaluation_service
        self._post_decision = post_decision_service

    async def run(self, as_of: datetime) -> ObservationJobResult:
        """执行一次有锁闭环；分阶段归类异常且绝不吞掉 cancellation。"""
        _require_utc(as_of)
        lock = PostgresAdvisoryLock(self._session_factory)
        if not await lock.acquire():
            logger.info("observation job 跳过：advisory lock 已被占用 as_of=%s", as_of)
            return ObservationJobResult(
                status="SKIPPED_LOCKED",
                as_of=as_of,
                stage="lock",
            )
        stage = "collect"
        try:
            stage = "resume_pending"
            try:
                recovered = await self._investigation.resume_pending()
                for outcome in recovered:
                    if outcome.status is SignalStatus.NOTIFIED:
                        await self._notification.deliver(outcome.signal_id)
            except asyncio.CancelledError:
                raise
            except Exception as error:  # noqa: BLE001 - pending 故障不阻断新周期采集
                logger.error(
                    "observation job pending 恢复失败 as_of=%s error_type=%s",
                    as_of,
                    type(error).__name__,
                )
            stage = "resume_notifications"
            try:
                await self._notification.recover_due()
            except asyncio.CancelledError:
                raise
            except Exception as error:  # noqa: BLE001 - 单个渠道故障不伪装采集结果
                logger.error(
                    "observation job 通知恢复失败 as_of=%s error_type=%s",
                    as_of,
                    type(error).__name__,
                )
            stage = "collect"
            collected_snapshot = await self._collector.collect(as_of)
            # 计划槽只定义窗口是否闭合；四组件全部到达的事件时间才定义可见性。
            data_available_at = collected_snapshot.data_available_at()
            stage = "post_decision_recovery"
            if self._post_decision is not None:
                await self._post_decision.recover_pending()
            stage = "evaluation"
            if self._evaluation is not None:
                await self._evaluation.recover_due(
                    evaluation_as_of=data_available_at
                )
            stage = "feature"
            features = self._feature_engine.calculate(
                FeatureWindow(
                    window_start=as_of
                    - timedelta(minutes=self._rule_config.window_minutes),
                    window_end=as_of,
                    snapshots=await self._load_window_snapshots(
                        window_end=as_of,
                        visibility_as_of=data_available_at,
                    ),
                ),
                data_available_at,
            )
            stage = "rule"
            rule_result = self._rule.evaluate(features, data_available_at)
            if not rule_result.matched:
                return ObservationJobResult(
                    status="COMPLETED",
                    as_of=as_of,
                    stage="rule_no_match",
                )
            stage = "investigation"
            outcome = await self._investigation.investigate(
                features=features,
                rule_result=rule_result,
                rule_config=self._rule_config,
                as_of=data_available_at,
            )
            notification_status: str | None = None
            if outcome.status is SignalStatus.NOTIFIED:
                stage = "notification"
                delivered = await self._notification.deliver(outcome.signal_id)
                notification_status = delivered.status
            return ObservationJobResult(
                status="COMPLETED",
                as_of=as_of,
                stage="completed" if not outcome.pending else "investigation_pending",
                signal_id=outcome.signal_id,
                notification_status=notification_status,
            )
        except asyncio.CancelledError:
            logger.info("observation job 被取消 stage=%s as_of=%s", stage, as_of)
            raise
        except Exception as error:  # noqa: BLE001 - scheduler 必须保留下一周期执行能力
            logger.error(
                "observation job 失败 stage=%s as_of=%s error_type=%s",
                stage,
                as_of,
                type(error).__name__,
            )
            return ObservationJobResult(
                status="FAILED",
                as_of=as_of,
                stage=stage,
                error_type=type(error).__name__,
            )
        finally:
            await asyncio.shield(lock.release())

    async def _load_window_snapshots(
        self,
        *,
        window_end: datetime,
        visibility_as_of: datetime,
    ) -> tuple[MarketSnapshot, ...]:
        """按计划槽闭合窗口，并只读取原子快照 cutoff 之前的真实 PG 行。"""
        async with self._session_factory() as session:
            rows = await MarketObservationRepository(session).list_window(
                instrument="BTC-USDT-SWAP",
                window_start=window_end
                - timedelta(minutes=self._rule_config.window_minutes),
                window_end=window_end,
                as_of=visibility_as_of,
            )
        return _snapshots_from_rows(rows)


def _snapshots_from_rows(
    rows: tuple[MarketObservationRecord, ...],
) -> tuple[MarketSnapshot, ...]:
    """按槽和 kind 重建快照；缺失、重复或空值交由特征层失败关闭。"""
    grouped: dict[datetime, dict[str, MarketObservationRecord]] = defaultdict(dict)
    for row in rows:
        if row.kind in grouped[row.collection_slot_at]:
            raise ValueError(f"WINDOW_SLOT_DUPLICATE_KIND: {row.kind}")
        grouped[row.collection_slot_at][row.kind] = row
    snapshots: list[MarketSnapshot] = []
    required = {"PRICE", "VOLUME_24H", "OPEN_INTEREST", "FUNDING_RATE"}
    for slot, values in sorted(grouped.items()):
        if set(values) != required:
            missing = ",".join(sorted(required.difference(values)))
            raise ValueError(f"MISSING_DATA: slot={slot.isoformat()}:{missing}")
        price = values["PRICE"]
        volume = values["VOLUME_24H"]
        open_interest = values["OPEN_INTEREST"]
        funding = values["FUNDING_RATE"]
        if any(
            row.numeric_value is None
            for row in (price, volume, open_interest, funding)
        ):
            raise ValueError("MISSING_DATA: observation numeric_value 为空")
        snapshots.append(
            MarketSnapshot(
                instrument="BTC-USDT-SWAP",
                price=cast(Decimal, price.numeric_value),
                volume_24h=cast(Decimal, volume.numeric_value),
                open_interest=cast(Decimal, open_interest.numeric_value),
                funding_rate=cast(Decimal, funding.numeric_value),
                price_observed_at=price.observed_at,
                volume_observed_at=volume.observed_at,
                open_interest_observed_at=open_interest.observed_at,
                funding_observed_at=funding.observed_at,
                collection_slot_at=slot,
            )
        )
    return tuple(snapshots)


def _require_utc(as_of: datetime) -> None:
    """调度边界只接受 UTC，防止本地时区生成另一条候选键。"""
    if as_of.tzinfo is None or as_of.utcoffset() != UTC.utcoffset(as_of):
        raise ValueError("as_of 必须使用 UTC")
