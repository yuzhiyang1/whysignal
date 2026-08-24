"""Outcome 与 UserFeedback 的 PostgreSQL-first Semantica outbox 编排。"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Literal, cast
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from whysignal.evidence.models import (
    EvidenceKind,
    EvidenceObservation,
    EvidenceOutcome,
    EvidenceRef,
    EvidenceUserFeedback,
    JsonValue,
)
from whysignal.evidence.port import EvidencePort
from whysignal.persistence.models import PostDecisionEvidenceOutboxRecord
from whysignal.persistence.repositories import (
    EvidenceRefRepository,
    LeaseLost,
    PostDecisionEvidenceLease,
    PostDecisionEvidenceOutboxRepository,
    SignalRepository,
)
from whysignal.signals.models import SignalStatus

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class EvidenceSyncResult:
    """一次 outbox 同步的公开状态；PENDING 不伪称证据已完成。"""

    status: Literal["PENDING", "RECORDED"]
    evidence_ref: EvidenceRef | None


class PostDecisionEvidenceService:
    """用 PG 不可变意图、租约心跳与 Semantica 幂等 ID 恢复事后证据。"""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        evidence_port: EvidencePort,
        *,
        lease_seconds: float = 60,
    ) -> None:
        if lease_seconds <= 0:
            raise ValueError("事后证据 lease_seconds 必须为正数")
        self._session_factory = session_factory
        self._evidence = evidence_port
        self._lease_seconds = lease_seconds
        self._worker_id = uuid4().hex

    async def process_aggregate(
        self,
        aggregate_kind: Literal["OUTCOME", "USER_FEEDBACK"],
        aggregate_id: UUID,
    ) -> EvidenceSyncResult:
        """处理一个已提交事实；并发调用只有成功 claim 者执行副作用。"""
        async with self._session_factory() as session:
            row = await PostDecisionEvidenceOutboxRepository(
                session
            ).find_by_aggregate(aggregate_kind, aggregate_id)
        if row is None:
            raise KeyError(f"事后证据 outbox 不存在：{aggregate_kind}/{aggregate_id}")
        if row.status == "RECORDED":
            return EvidenceSyncResult("RECORDED", _required_ref(row.evidence_ref))
        return await self._process_outbox(row.id)

    async def recover_pending(self, *, limit: int = 100) -> tuple[EvidenceSyncResult, ...]:
        """按稳定顺序恢复 pending outbox；单条外部失败不阻断其他事实。"""
        if not 1 <= limit <= 1000:
            raise ValueError("事后证据恢复 limit 必须位于 1 到 1000")
        async with self._session_factory() as session:
            rows = await PostDecisionEvidenceOutboxRepository(session).list_pending(
                limit=limit
            )
        results: list[EvidenceSyncResult] = []
        for row in rows:
            try:
                results.append(await self._process_outbox(row.id))
            except asyncio.CancelledError:
                raise
            except Exception as error:  # noqa: BLE001 - 单条破损不阻断其余恢复
                logger.error(
                    "事后证据恢复失败 outbox_id=%s error_type=%s",
                    row.id,
                    type(error).__name__,
                )
        return tuple(results)

    async def _process_outbox(self, outbox_id: UUID) -> EvidenceSyncResult:
        """claim 后在事务外写 Semantica，再以 fence 提交 EvidenceRef。"""
        now = datetime.now(UTC)
        async with self._session_factory() as session, session.begin():
            claimed = await PostDecisionEvidenceOutboxRepository(session).claim(
                outbox_id=outbox_id,
                owner=self._worker_id,
                now=now,
                lease_expires_at=self._lease_deadline(),
            )
        if claimed is None:
            async with self._session_factory() as session:
                row = await session.get(
                    PostDecisionEvidenceOutboxRecord,
                    outbox_id,
                )
            if row is not None and row.status == "RECORDED":
                return EvidenceSyncResult("RECORDED", _required_ref(row.evidence_ref))
            return EvidenceSyncResult("PENDING", None)

        row, lease = claimed
        payload = cast(dict[str, JsonValue], dict(row.payload))
        try:
            evidence_ref = await self._run_fenced_semantica(lease, payload)
        except asyncio.CancelledError:
            await self._release(lease, "CancelledError")
            raise
        except Exception as error:  # noqa: BLE001 - 外部证据失败保留 PG 事实等待恢复
            await self._release(lease, type(error).__name__)
            return EvidenceSyncResult("PENDING", None)

        async with self._session_factory() as session, session.begin():
            repository = PostDecisionEvidenceOutboxRepository(session)
            await repository.complete_fenced(
                lease,
                evidence_ref=_ref_payload(evidence_ref),
            )
            await EvidenceRefRepository(session).get_or_create(
                lease.signal_id,
                evidence_ref,
            )
            if row.aggregate_kind == "OUTCOME":
                signal = await SignalRepository(session).lock_for_update(lease.signal_id)
                if SignalStatus(signal.status) is not SignalStatus.EVALUATED:
                    await SignalRepository(session).transition_status(
                        signal,
                        SignalStatus.EVALUATED,
                    )
        return EvidenceSyncResult("RECORDED", evidence_ref)

    async def _run_fenced_semantica(
        self,
        lease: PostDecisionEvidenceLease,
        payload: Mapping[str, JsonValue],
    ) -> EvidenceRef:
        """同步调用 settle 前持续心跳；取消只取消等待，不取消底层线程。"""

        async def heartbeat() -> None:
            interval = max(0.01, self._lease_seconds / 3)
            while True:
                await asyncio.sleep(interval)
                async with self._session_factory() as session, session.begin():
                    await PostDecisionEvidenceOutboxRepository(session).renew_fenced(
                        lease,
                        lease_expires_at=self._lease_deadline(),
                    )

        operation = asyncio.create_task(
            asyncio.to_thread(_write_post_decision_evidence, self._evidence, payload)
        )
        heartbeat_task = asyncio.create_task(heartbeat())
        try:
            done, _ = await asyncio.wait(
                {operation, heartbeat_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
        except asyncio.CancelledError:
            await _settle_operation(operation, heartbeat_task)
            raise
        if heartbeat_task in done:
            await _settle_operation(operation, heartbeat_task)
            await heartbeat_task  # pragma: no cover - 心跳结束必然是异常
            raise RuntimeError("事后证据 heartbeat 意外正常结束")  # pragma: no cover
        await _stop_task(heartbeat_task)
        return await operation

    async def _release(
        self,
        lease: PostDecisionEvidenceLease,
        error_type: str,
    ) -> None:
        """只释放当前 epoch；已被接管时不覆盖新 owner。"""
        try:
            async with self._session_factory() as session, session.begin():
                await PostDecisionEvidenceOutboxRepository(session).release_fenced(
                    lease,
                    error_type=error_type,
                )
        except LeaseLost:
            logger.warning("事后证据租约释放时已丢失 outbox_id=%s", lease.outbox_id)

    def _lease_deadline(self) -> datetime:
        """生成当前 worker 下一次心跳前的 UTC 租约截止时间。"""
        return datetime.now(UTC) + timedelta(seconds=self._lease_seconds)


async def _settle_operation(
    operation: asyncio.Task[EvidenceRef],
    heartbeat: asyncio.Task[None],
) -> None:
    """不可取消地等待同步证据调用 settle，再回收 heartbeat。"""
    cancelled = False
    while not operation.done():
        try:
            await asyncio.shield(operation)
        except asyncio.CancelledError:
            cancelled = True
            continue
        except Exception:  # noqa: BLE001 - 这里只确认线程已结束
            break
    await _stop_task(heartbeat)
    if operation.done() and not operation.cancelled():
        operation.exception()
    if cancelled:
        raise asyncio.CancelledError


async def _stop_task(task: asyncio.Task[None]) -> None:
    """取消并回收已不再需要的 heartbeat。"""
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


def _write_post_decision_evidence(
    evidence: EvidencePort,
    payload: Mapping[str, JsonValue],
) -> EvidenceRef:
    """从不可变 JSON payload 重建领域对象，并幂等写入 Semantica。"""
    kind = str(payload.get("aggregate_kind"))
    if kind == "OUTCOME":
        candidate_ref = _ref(cast(Mapping[str, object], payload["candidate_ref"]))
        observations = tuple(
            EvidenceObservation(
                external_id=str(item["external_id"]),
                observed_at=_utc(item["observed_at"]),
                source=str(item["source"]),
                content_hash=str(item["content_hash"]),
                metadata=cast(Mapping[str, JsonValue], item["metadata"]),
            )
            for item in cast(list[dict[str, object]], payload["observations"])
        )
        observation_refs = tuple(
            evidence.record_observation(observation) for observation in observations
        )
        raw = cast(Mapping[str, object], payload["outcome"])
        outcome = EvidenceOutcome(
            external_id=str(raw["external_id"]),
            outcome_id=str(raw["outcome_id"]),
            signal_id=str(raw["signal_id"]),
            evaluated_at=_utc(raw["evaluated_at"]),
            evaluation_due_at=_utc(raw["evaluation_due_at"]),
            direction=cast(Literal["UP", "DOWN", "FLAT"], raw["direction"]),
            realized_return_pct=Decimal(str(raw["realized_return_pct"])),
            max_abs_move_pct=Decimal(str(raw["max_abs_move_pct"])),
            evaluation_version=str(raw["evaluation_version"]),
            content_hash=str(raw["content_hash"]),
            metadata=cast(Mapping[str, JsonValue], raw["metadata"]),
        )
        result = evidence.record_outcome(outcome, candidate_ref, observation_refs)
    elif kind == "USER_FEEDBACK":
        decision_ref = _ref(cast(Mapping[str, object], payload["decision_ref"]))
        raw = cast(Mapping[str, object], payload["feedback"])
        feedback = EvidenceUserFeedback(
            external_id=str(raw["external_id"]),
            feedback_id=str(raw["feedback_id"]),
            signal_id=str(raw["signal_id"]),
            submitted_at=_utc(raw["submitted_at"]),
            feedback_type=cast(
                Literal["VALUABLE", "NOISE", "EXPLANATION_ERROR"],
                raw["feedback_type"],
            ),
            comment=cast(str | None, raw["comment"]),
            content_hash=str(raw["content_hash"]),
            metadata=cast(Mapping[str, JsonValue], raw["metadata"]),
        )
        result = evidence.record_feedback(feedback, decision_ref)
    else:
        raise ValueError("未知事后证据 aggregate_kind")
    evidence.flush()
    return result


def _required_ref(payload: dict[str, object] | None) -> EvidenceRef:
    """RECORDED outbox 必须携带完整稳定 EvidenceRef。"""
    if payload is None:
        raise RuntimeError("RECORDED 事后证据缺少 EvidenceRef")
    return _ref(payload)


def _ref(payload: Mapping[str, object]) -> EvidenceRef:
    """从 JSONB 恢复稳定证据引用。"""
    return EvidenceRef(
        entity_id=str(payload["entity_id"]),
        kind=EvidenceKind(str(payload["kind"])),
        occurred_at=_utc(payload["occurred_at"]),
        content_hash=str(payload["content_hash"]),
    )


def _ref_payload(ref: EvidenceRef) -> dict[str, JsonValue]:
    """把稳定引用编码为可迁移 JSONB。"""
    return {
        "entity_id": ref.entity_id,
        "kind": ref.kind.value,
        "occurred_at": ref.occurred_at.isoformat(),
        "content_hash": ref.content_hash,
    }


def _utc(value: object) -> datetime:
    """解析 outbox 时间并拒绝非 UTC 数据。"""
    parsed = datetime.fromisoformat(str(value))
    if parsed.tzinfo is None or parsed.utcoffset() != UTC.utcoffset(parsed):
        raise ValueError("事后证据时间必须使用 UTC")
    return parsed
