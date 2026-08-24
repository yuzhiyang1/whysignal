"""基于 PostgreSQL 冲突处理的幂等仓储。"""

from hashlib import sha256

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from whysignal.persistence.models import NotificationAttemptRecord, SignalRecord
from whysignal.signals.models import SignalCandidate, SignalStatus, SuccessfulNotification


class SignalRepository:
    """持久化候选信号并复用相同规则窗口的既有记录。"""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_or_create(self, candidate: SignalCandidate) -> SignalRecord:
        """以数据库唯一键原子写入，冲突时读取原记录。"""
        idempotency_key = _signal_idempotency_key(candidate)
        statement = (
            insert(SignalRecord)
            .values(
                idempotency_key=idempotency_key,
                instrument=candidate.instrument,
                rule_version=candidate.rule_version,
                window_start=candidate.window_start,
                window_end=candidate.window_end,
                status=SignalStatus.CANDIDATE,
                summary=candidate.summary,
                score=candidate.score,
                snapshot=dict(candidate.snapshot),
            )
            .on_conflict_do_nothing()
            .returning(SignalRecord)
        )
        inserted = (await self._session.scalars(statement)).one_or_none()
        if inserted is not None:
            return inserted

        existing = await self._session.scalar(
            select(SignalRecord).where(
                SignalRecord.instrument == candidate.instrument,
                SignalRecord.rule_version == candidate.rule_version,
                SignalRecord.window_start == candidate.window_start,
            )
        )
        if existing is None:  # pragma: no cover - 仅在数据库约束被外部破坏时发生
            raise RuntimeError("信号幂等冲突后未找到原记录")
        return existing


class NotificationRepository:
    """以信号与渠道为边界保存一次成功通知。"""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def record_success(
        self, notification: SuccessfulNotification
    ) -> NotificationAttemptRecord:
        """原子记录成功通知，重复调用返回先前的成功记录。"""
        idempotency_key = _notification_idempotency_key(notification)
        statement = (
            insert(NotificationAttemptRecord)
            .values(
                signal_id=notification.signal_id,
                channel=notification.channel,
                status="SUCCEEDED",
                idempotency_key=idempotency_key,
                provider_message_id=notification.provider_message_id,
                delivered_at=notification.delivered_at,
                response_snapshot=dict(notification.response_snapshot),
            )
            .on_conflict_do_nothing()
            .returning(NotificationAttemptRecord)
        )
        inserted = (await self._session.scalars(statement)).one_or_none()
        if inserted is not None:
            return inserted

        existing = await self._session.scalar(
            select(NotificationAttemptRecord).where(
                NotificationAttemptRecord.signal_id == notification.signal_id,
                NotificationAttemptRecord.channel == notification.channel,
                NotificationAttemptRecord.status == "SUCCEEDED",
            )
        )
        if existing is None:  # pragma: no cover - 仅在数据库约束被外部破坏时发生
            raise RuntimeError("通知幂等冲突后未找到原记录")
        return existing


def _signal_idempotency_key(candidate: SignalCandidate) -> str:
    """从稳定业务唯一键生成固定长度幂等键。"""
    raw_key = "|".join(
        (
            candidate.instrument,
            candidate.rule_version,
            candidate.window_start.isoformat(),
        )
    )
    return sha256(raw_key.encode("utf-8")).hexdigest()


def _notification_idempotency_key(notification: SuccessfulNotification) -> str:
    """从信号、渠道和成功结果生成稳定幂等键。"""
    raw_key = f"{notification.signal_id}|{notification.channel}|SUCCEEDED"
    return sha256(raw_key.encode("utf-8")).hexdigest()
