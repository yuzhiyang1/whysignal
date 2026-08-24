"""以站内信号为事实源的幂等外部通知服务。"""

import asyncio
import json
import logging
import math
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from uuid import UUID, uuid4

from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from whysignal.agent.models import InvestigationResult
from whysignal.notifications.models import NotificationDeliveryOutcome, SignalNotificationCard
from whysignal.notifications.ports import NotificationDeliveryError, NotificationPort
from whysignal.persistence.models import SignalRecord
from whysignal.persistence.repositories import NotificationRepository, SignalRepository
from whysignal.signals.models import NotificationChannel, SignalStatus

logger = logging.getLogger(__name__)

_DISCLAIMER = "仅用于信息研究与风险观察，不构成投资建议，也不提供自动交易能力。"
_VALIDATION_WARNING = "演示阈值，未经历史验证"


class NotificationPayloadConflict(RuntimeError):
    """成功渠道记录对应的卡片内容与当前不可变信号快照不一致。"""


class NotificationService:
    """串行化同信号渠道投递，并在 PostgreSQL 中保存可审计结果。"""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        delivery_port: NotificationPort | None,
        *,
        web_base_url: str,
        clock: Callable[[], datetime] | None = None,
        max_attempts: int = 3,
        retry_base_seconds: float = 30.0,
        retry_max_seconds: float = 300.0,
        pending_stale_seconds: float = 30.0,
    ) -> None:
        """注入固定渠道端口；None 表示只保留站内信号。"""
        if not web_base_url.startswith(("http://", "https://")):
            raise ValueError("web_base_url 必须是 HTTP(S) URL")
        if max_attempts < 1:
            raise ValueError("max_attempts 必须大于 0")
        if retry_base_seconds <= 0 or retry_max_seconds < retry_base_seconds:
            raise ValueError("retry backoff 配置无效")
        if pending_stale_seconds < 0:
            raise ValueError("pending_stale_seconds 不能小于 0")
        self._session_factory = session_factory
        self._delivery_port = delivery_port
        self._web_base_url = web_base_url.rstrip("/")
        self._clock = clock or (lambda: datetime.now(UTC))
        self._max_attempts = max_attempts
        self._retry_base_seconds = retry_base_seconds
        self._retry_max_seconds = retry_max_seconds
        self._pending_stale_seconds = pending_stale_seconds

    async def recover_due(
        self, *, limit: int = 100
    ) -> tuple[NotificationDeliveryOutcome, ...]:
        """隔离遗留 PENDING，并处理新 NOTIFIED 或已到期 FAILED。"""
        if not 1 <= limit <= 1000:
            raise ValueError("limit 必须在 1..1000")
        now = self._clock()
        _require_utc(now)
        async with self._session_factory() as session, session.begin():
            repository = NotificationRepository(session)
            await repository.quarantine_stale_pending(
                channel=NotificationChannel.FEISHU,
                stale_before=now - timedelta(seconds=self._pending_stale_seconds),
            )
            signal_ids = await repository.list_due_signal_ids(
                channel=NotificationChannel.FEISHU,
                now=now,
                max_attempts=self._max_attempts,
                limit=limit,
            )
        outcomes: list[NotificationDeliveryOutcome] = []
        for signal_id in signal_ids:
            outcomes.append(await self.deliver(signal_id))
        return tuple(outcomes)

    async def deliver(self, signal_id: UUID) -> NotificationDeliveryOutcome:
        """仅投递 NOTIFIED，成功后幂等返回，失败则保留尝试供下次重试。"""
        now = self._clock()
        _require_utc(now)
        async with self._session_factory() as session, session.begin():
            signal = await SignalRepository(session).lock_for_update(signal_id)
            if SignalStatus(signal.status) is not SignalStatus.NOTIFIED:
                return NotificationDeliveryOutcome(
                    signal_id=signal_id,
                    status="SKIPPED",
                    reason="SIGNAL_NOT_NOTIFIED",
                )
            try:
                card = _build_card(signal, self._web_base_url)
            except (KeyError, TypeError, ValueError, ValidationError) as error:
                raise NotificationPayloadConflict("信号通知快照无效") from error
            payload_hash = _payload_hash(card)
            repository = NotificationRepository(session)
            existing = await repository.find_delivery_barrier(
                signal_id=signal_id,
                channel=NotificationChannel.FEISHU,
            )
            if existing is not None:
                if existing.response_snapshot.get("payload_hash") != payload_hash:
                    raise NotificationPayloadConflict("既有成功通知对应不同 payload")
                if existing.status == "SUCCEEDED":
                    return NotificationDeliveryOutcome(
                        signal_id=signal_id,
                        status="SUCCEEDED",
                        attempt_id=existing.id,
                    )
                return NotificationDeliveryOutcome(
                    signal_id=signal_id,
                    status="UNKNOWN",
                    attempt_id=existing.id,
                    reason="DELIVERY_STATE_UNCERTAIN",
                )
            if self._delivery_port is None:
                return NotificationDeliveryOutcome(
                    signal_id=signal_id,
                    status="SKIPPED",
                    reason="FEISHU_NOT_CONFIGURED",
                )
            latest = await repository.find_latest(
                signal_id=signal_id,
                channel=NotificationChannel.FEISHU,
            )
            attempt_count = 1
            if latest is not None:
                if latest.response_snapshot.get("payload_hash") != payload_hash:
                    raise NotificationPayloadConflict("既有通知 attempt 对应不同 payload")
                if latest.status == "FAILED":
                    retryable = bool(latest.response_snapshot.get("retryable"))
                    if (
                        not retryable
                        or latest.next_attempt_at is None
                        or latest.attempt_count >= self._max_attempts
                    ):
                        return NotificationDeliveryOutcome(
                            signal_id=signal_id,
                            status="FAILED",
                            attempt_id=latest.id,
                            retryable=False,
                            reason="DELIVERY_RETRY_EXHAUSTED",
                        )
                    if latest.next_attempt_at > now:
                        return NotificationDeliveryOutcome(
                            signal_id=signal_id,
                            status="FAILED",
                            attempt_id=latest.id,
                            retryable=True,
                            reason=latest.error_message,
                        )
                    attempt_count = latest.attempt_count + 1
            attempt_id = uuid4()
            await repository.create_pending(
                attempt_id=attempt_id,
                signal_id=signal_id,
                channel=NotificationChannel.FEISHU,
                idempotency_key=_attempt_key(signal_id, payload_hash, attempt_id),
                response_snapshot={"payload_hash": payload_hash},
                attempt_count=attempt_count,
            )

        try:
            receipt = await self._delivery_port.send(card, attempt_id=str(attempt_id))
        except NotificationDeliveryError as error:
            if error.delivery_uncertain:
                await asyncio.shield(
                    self._mark_unknown(attempt_id, error_message=error.code)
                )
                return NotificationDeliveryOutcome(
                    signal_id=signal_id,
                    status="UNKNOWN",
                    attempt_id=attempt_id,
                    reason=error.code,
                )
            async with self._session_factory() as session, session.begin():
                failed = await NotificationRepository(session).mark_failed(
                    attempt_id=attempt_id,
                    error_message=error.code,
                    response_snapshot={
                        "http_status": error.http_status,
                        "retryable": error.retryable,
                    },
                    next_attempt_at=(
                        now + timedelta(seconds=self._retry_delay(error, attempt_count))
                        if error.retryable and attempt_count < self._max_attempts
                        else None
                    ),
                )
            logger.warning(
                "飞书通知失败 attempt_id=%s http_status=%s",
                failed.id,
                error.http_status,
            )
            return NotificationDeliveryOutcome(
                signal_id=signal_id,
                status="FAILED",
                attempt_id=failed.id,
                retryable=error.retryable and attempt_count < self._max_attempts,
                reason=error.code,
            )
        except BaseException as error:
            # cancellation/进程级异常可能发生在请求已经发出之后；先留下保守审计再原样传播。
            await asyncio.shield(
                self._mark_unknown(
                    attempt_id,
                    error_message=f"DELIVERY_INTERRUPTED:{type(error).__name__}",
                )
            )
            raise

        try:
            async with self._session_factory() as session, session.begin():
                succeeded = await NotificationRepository(session).mark_succeeded(
                    attempt_id=attempt_id,
                    provider_message_id=receipt.provider_message_id,
                    delivered_at=receipt.delivered_at,
                    http_status=receipt.http_status,
                )
        except BaseException as error:
            # 已拿到成功响应但本地持久化失败时，重复发送的风险高于漏发。
            await asyncio.shield(
                self._mark_unknown(
                    attempt_id,
                    error_message=f"SUCCESS_PERSISTENCE_FAILED:{type(error).__name__}",
                )
            )
            if isinstance(error, asyncio.CancelledError):
                raise
            return NotificationDeliveryOutcome(
                signal_id=signal_id,
                status="UNKNOWN",
                attempt_id=attempt_id,
                reason="SUCCESS_PERSISTENCE_FAILED",
            )
        else:
            logger.info(
                "飞书通知成功 attempt_id=%s http_status=%s",
                succeeded.id,
                receipt.http_status,
            )
            return NotificationDeliveryOutcome(
                signal_id=signal_id,
                status="SUCCEEDED",
                attempt_id=succeeded.id,
            )

    async def _mark_unknown(self, attempt_id: UUID, *, error_message: str) -> None:
        """用独立短事务保存不可自动重试状态。"""
        async with self._session_factory() as session, session.begin():
            await NotificationRepository(session).mark_unknown(
                attempt_id=attempt_id,
                error_message=error_message,
            )

    def _retry_delay(
        self, error: NotificationDeliveryError, attempt_count: int
    ) -> float:
        """优先采用安全 Retry-After，并把指数退避限制在固定上界内。"""
        retry_after = error.retry_after_seconds
        if retry_after is None or not math.isfinite(retry_after) or retry_after < 0:
            retry_after = self._retry_base_seconds * (2 ** (attempt_count - 1))
        return min(retry_after, self._retry_max_seconds)


def _build_card(signal: SignalRecord, web_base_url: str) -> SignalNotificationCard:
    """只从站内信号不可变快照生成卡片，不读取账户或仓位。"""
    snapshot = signal.snapshot
    result = InvestigationResult.model_validate(snapshot["investigation_result"])
    if result.decision != "NOTIFY":
        raise ValueError("NOTIFIED 快照 decision 必须为 NOTIFY")
    feature = snapshot["feature"]
    rule_config = snapshot["rule_config"]
    if not isinstance(feature, Mapping) or not isinstance(rule_config, Mapping):
        raise ValueError("通知快照缺少 investigation_result 或 feature")
    validation_status = snapshot.get("validation_status")
    if (
        validation_status != "UNVALIDATED_DEMO_DEFAULT"
        or rule_config.get("validation_status") != validation_status
    ):
        raise ValueError("通知快照 validation_status 无效")
    threshold = rule_config.get("max_staleness_seconds")
    if not isinstance(threshold, int) or isinstance(threshold, bool) or threshold < 0:
        raise ValueError("通知快照 max_staleness_seconds 无效")
    as_of = datetime.fromisoformat(str(snapshot["as_of"]))
    latest = datetime.fromisoformat(str(feature["latest_observed_at"]))
    oldest = datetime.fromisoformat(
        str(feature["latest_snapshot_oldest_component_at"])
    )
    return SignalNotificationCard.model_validate(
        {
            "signal_id": signal.id,
            "instrument": signal.instrument,
            "summary": signal.summary,
            "data_as_of": as_of,
            "latest_observed_at": latest,
            "oldest_component_observed_at": oldest,
            "data_age_seconds": (as_of - oldest).total_seconds(),
            "data_freshness_threshold_seconds": threshold,
            "validation_status": validation_status,
            "validation_warning": _VALIDATION_WARNING,
            "confirmed_facts": [item.model_dump() for item in result.confirmed_facts],
            "supporting_evidence": [
                item.model_dump() for item in result.supporting_evidence
            ],
            "counter_evidence": [
                item.model_dump() for item in result.counter_evidence
            ],
            "unknowns": result.unknowns,
            "explanation": result.explanation,
            "confidence": result.confidence,
            "next_conditions": result.next_conditions,
            "evidence_url": f"{web_base_url}/api/signals/{signal.id}/evidence",
            "feedback_url": f"{web_base_url}/signals/{signal.id}",
            "disclaimer": _DISCLAIMER,
        }
    )


def _payload_hash(card: SignalNotificationCard) -> str:
    """计算卡片业务载荷哈希，用于发现幂等键被不同内容复用。"""
    canonical = json.dumps(
        card.model_dump(mode="json"),
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )
    return sha256(canonical.encode("utf-8")).hexdigest()


def _attempt_key(signal_id: UUID, payload_hash: str, attempt_id: UUID) -> str:
    """把每次 durable attempt 与不可变卡片内容绑定。"""
    raw = f"{signal_id}|FEISHU|{payload_hash}|{attempt_id}"
    return sha256(raw.encode("utf-8")).hexdigest()


def _require_utc(value: datetime) -> None:
    """重试时间必须是明确 UTC，避免本地时区提前或延后投递。"""
    if value.tzinfo is None or value.utcoffset() != UTC.utcoffset(value):
        raise ValueError("clock 必须返回 UTC 时间")
