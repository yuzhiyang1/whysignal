"""以站内信号为事实源的幂等外部通知服务。"""

import json
import logging
from collections.abc import Mapping
from datetime import datetime
from hashlib import sha256
from uuid import UUID, uuid4

from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from whysignal.notifications.models import (
    NotificationDeliveryOutcome,
    NotificationReceipt,
    SignalNotificationCard,
)
from whysignal.notifications.ports import NotificationDeliveryError, NotificationPort
from whysignal.persistence.models import NotificationAttemptRecord, SignalRecord
from whysignal.persistence.repositories import NotificationRepository, SignalRepository
from whysignal.signals.models import NotificationChannel, SignalStatus, SuccessfulNotification

logger = logging.getLogger(__name__)

_DISCLAIMER = "仅用于信息研究与风险观察，不构成投资建议，也不提供自动交易能力。"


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
    ) -> None:
        """注入固定渠道端口；None 表示只保留站内信号。"""
        if not web_base_url.startswith(("http://", "https://")):
            raise ValueError("web_base_url 必须是 HTTP(S) URL")
        self._session_factory = session_factory
        self._delivery_port = delivery_port
        self._web_base_url = web_base_url.rstrip("/")

    async def deliver(self, signal_id: UUID) -> NotificationDeliveryOutcome:
        """仅投递 NOTIFIED，成功后幂等返回，失败则保留尝试供下次重试。"""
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
            existing = await repository.find_success(
                signal_id=signal_id,
                channel=NotificationChannel.FEISHU,
            )
            if existing is not None:
                if existing.response_snapshot.get("payload_hash") != payload_hash:
                    raise NotificationPayloadConflict("既有成功通知对应不同 payload")
                return NotificationDeliveryOutcome(
                    signal_id=signal_id,
                    status="SUCCEEDED",
                    attempt_id=existing.id,
                )
            if self._delivery_port is None:
                return NotificationDeliveryOutcome(
                    signal_id=signal_id,
                    status="SKIPPED",
                    reason="FEISHU_NOT_CONFIGURED",
                )

            request_attempt_id = uuid4().hex
            try:
                receipt = await self._delivery_port.send(
                    card,
                    attempt_id=request_attempt_id,
                )
            except NotificationDeliveryError as error:
                failed = await repository.record_failure(
                    signal_id=signal_id,
                    channel=NotificationChannel.FEISHU,
                    idempotency_key=_failure_key(
                        signal_id, payload_hash, request_attempt_id
                    ),
                    error_message=error.code,
                    response_snapshot={
                        "http_status": error.http_status,
                        "payload_hash": payload_hash,
                        "retryable": error.retryable,
                    },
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
                    retryable=error.retryable,
                    reason=error.code,
                )

            succeeded = await _record_success(
                repository,
                signal_id=signal_id,
                receipt=receipt,
                payload_hash=payload_hash,
            )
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


async def _record_success(
    repository: NotificationRepository,
    *,
    signal_id: UUID,
    receipt: NotificationReceipt,
    payload_hash: str,
) -> NotificationAttemptRecord:
    """把外部成功回执规范化后交给唯一索引收敛。"""
    return await repository.record_success(
        SuccessfulNotification(
            signal_id=signal_id,
            channel=NotificationChannel.FEISHU,
            delivered_at=receipt.delivered_at,
            provider_message_id=receipt.provider_message_id,
            response_snapshot={
                "http_status": receipt.http_status,
                "payload_hash": payload_hash,
            },
        )
    )


def _build_card(signal: SignalRecord, web_base_url: str) -> SignalNotificationCard:
    """只从站内信号不可变快照生成卡片，不读取账户或仓位。"""
    snapshot = signal.snapshot
    result = snapshot["investigation_result"]
    feature = snapshot["feature"]
    if not isinstance(result, Mapping) or not isinstance(feature, Mapping):
        raise ValueError("通知快照缺少 investigation_result 或 feature")
    as_of = datetime.fromisoformat(str(snapshot["as_of"]))
    latest = datetime.fromisoformat(str(feature["latest_observed_at"]))
    return SignalNotificationCard.model_validate(
        {
            "signal_id": signal.id,
            "instrument": signal.instrument,
            "summary": signal.summary,
            "data_as_of": as_of,
            "latest_observed_at": latest,
            "data_age_seconds": (as_of - latest).total_seconds(),
            "confirmed_facts": result["confirmed_facts"],
            "supporting_evidence": result["supporting_evidence"],
            "counter_evidence": result["counter_evidence"],
            "unknowns": result["unknowns"],
            "explanation": result["explanation"],
            "confidence": result["confidence"],
            "next_conditions": result["next_conditions"],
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


def _failure_key(signal_id: UUID, payload_hash: str, attempt_id: str) -> str:
    """每次失败保留独立记录，同时把业务内容绑定进幂等键。"""
    raw = f"{signal_id}|FEISHU|{payload_hash}|{attempt_id}"
    return sha256(raw.encode("utf-8")).hexdigest()
