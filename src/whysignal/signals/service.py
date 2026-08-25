"""候选信号、数据库事实、调查模型与 EvidencePort 的核心编排。"""

import asyncio
import json
import logging
from collections import defaultdict
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from enum import Enum
from hashlib import sha256
from typing import Literal, TypeVar, cast
from uuid import UUID, uuid4

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from whysignal.agent.investigator import Investigator
from whysignal.agent.models import (
    ContextEvidence,
    EvidencePackageItem,
    InvestigationRequest,
    InvestigationResult,
)
from whysignal.agent.ports import ContextSourcePort, InvestigationModelPort
from whysignal.evidence.models import (
    EvidenceDecision,
    EvidenceFeature,
    EvidenceKind,
    EvidenceObservation,
    EvidenceRef,
    EvidenceRuleCondition,
    EvidenceSignalCandidate,
    JsonValue,
    make_evidence_ref,
)
from whysignal.evidence.port import EvidencePort
from whysignal.features.engine import FeatureCalculationError, FeatureEngine
from whysignal.features.models import FeatureResult, FeatureWindow
from whysignal.market.models import MarketSnapshot
from whysignal.persistence.models import (
    InvestigationAttemptRecord,
    MarketObservationRecord,
    SignalRecord,
)
from whysignal.persistence.repositories import (
    AttemptLease,
    DerivedFeatureRepository,
    EvidenceRefRepository,
    InvestigationAttemptRepository,
    LeaseLost,
    MarketObservationRepository,
    SignalRepository,
)
from whysignal.rules.models import (
    CandidateObservation,
    RuleCondition,
    ShortCrowdingConfig,
    ShortCrowdingResult,
)
from whysignal.signals.models import InvestigationPhase, SignalCandidate, SignalStatus

_TERMINAL_STATUSES = frozenset(
    {
        SignalStatus.NOTIFIED,
        SignalStatus.SUPPRESSED,
        SignalStatus.INCONCLUSIVE,
        SignalStatus.EVALUATED,
    }
)
_ExternalResult = TypeVar("_ExternalResult")
logger = logging.getLogger(__name__)
_CANDIDATE_LOCK_STRIPES = 64


@dataclass(frozen=True, slots=True)
class SignalInvestigationOutcome:
    """一次终态结果或等待可恢复外部副作用的调查状态。"""

    signal_id: UUID
    status: SignalStatus
    result: InvestigationResult | None
    decision_ref: EvidenceRef | None
    pending: bool = False


class ContextPreparationError(RuntimeError):
    """Context 规范化或 allowlist 计划构建失败的稳定安全错误类型。"""


class EmptyContextSource:
    """默认不补充上下文，保持 v0.1 纯公共行情基线。"""

    async def load_context(
        self,
        *,
        candidate_key: str,
        instrument: str,
        as_of: datetime,
    ) -> Sequence[ContextEvidence]:
        """返回空上下文；参数仅用于满足窄端口。"""
        del candidate_key, instrument, as_of
        return ()


class SignalInvestigationService:
    """以短事务、租约与稳定 outbox 串联 PG、模型和 Semantica。"""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        evidence_port: EvidencePort,
        model_port: InvestigationModelPort,
        *,
        model_timeout_seconds: float = 15.0,
        context_source: ContextSourcePort | None = None,
        lease_seconds: float = 60.0,
        context_timeout_seconds: float = 15.0,
        semantica_timeout_seconds: float = 15.0,
        heartbeat_enabled: bool = True,
        fault_injector: Callable[[str], None] | None = None,
    ) -> None:
        """注入窄端口；worker 只处理 BTC 市场证据，不持有交易能力。"""
        if min(lease_seconds, context_timeout_seconds, semantica_timeout_seconds) <= 0:
            raise ValueError("租约与外部调用超时必须为正数")
        self._session_factory = session_factory
        self._evidence = evidence_port
        self._investigator = Investigator(
            model_port,
            timeout_seconds=model_timeout_seconds,
        )
        self._context_source = context_source or EmptyContextSource()
        self._lease_seconds = lease_seconds
        self._context_timeout_seconds = context_timeout_seconds
        self._model_timeout_seconds = model_timeout_seconds + max(0.1, lease_seconds)
        self._semantica_timeout_seconds = semantica_timeout_seconds
        self._heartbeat_enabled = heartbeat_enabled
        self._worker_id = uuid4().hex
        self._fault_injector = fault_injector or (lambda phase: None)
        # 固定条带数限制进程内内存；真正的跨实例正确性仍由 PG lease/fencing 保证。
        self._candidate_locks = tuple(
            asyncio.Lock() for _ in range(_CANDIDATE_LOCK_STRIPES)
        )

    async def investigate(
        self,
        *,
        features: FeatureResult,
        rule_result: ShortCrowdingResult,
        rule_config: ShortCrowdingConfig,
        as_of: datetime,
    ) -> SignalInvestigationOutcome:
        """按持久化 phase 恢复调查；任何外部调用都不占用 PG 事务。"""
        _validate_inputs(features, rule_result, rule_config, as_of)
        lock = self._candidate_lock_for(rule_result.idempotency_key)
        async with lock:
            return await self._investigate_locked(
                features=features,
                rule_result=rule_result,
                rule_config=rule_config,
                as_of=as_of,
            )

    def _candidate_lock_for(self, candidate_key: str) -> asyncio.Lock:
        """把任意历史候选稳定映射到固定条带，避免按候选永久保留 Lock。"""
        digest = sha256(candidate_key.encode("utf-8")).digest()
        index = int.from_bytes(digest[:8], byteorder="big") % len(self._candidate_locks)
        return self._candidate_locks[index]

    async def resume_pending(
        self, *, limit: int = 100
    ) -> tuple[SignalInvestigationOutcome, ...]:
        """从持久化快照恢复 INVESTIGATING，不依赖当前周期生成新 candidate。"""
        if not 1 <= limit <= 1000:
            raise ValueError("pending resume limit 必须位于 1 到 1000")
        async with self._session_factory() as session:
            signals = tuple(
                await session.scalars(
                    select(SignalRecord)
                    .where(SignalRecord.status == SignalStatus.INVESTIGATING)
                    .order_by(SignalRecord.created_at, SignalRecord.id)
                    .limit(limit)
                )
            )
        outcomes: list[SignalInvestigationOutcome] = []
        for signal in signals:
            try:
                features, rule_result, rule_config, as_of = _resume_inputs(signal)
                outcomes.append(
                    await self.investigate(
                        features=features,
                        rule_result=rule_result,
                        rule_config=rule_config,
                        as_of=as_of,
                    )
                )
            except asyncio.CancelledError:
                raise
            except Exception as error:  # noqa: BLE001 - 单条破损不能阻断其他 pending
                logger.error(
                    "pending investigation 恢复失败 signal_id=%s error_type=%s",
                    signal.id,
                    type(error).__name__,
                )
        return tuple(outcomes)

    async def _investigate_locked(
        self,
        *,
        features: FeatureResult,
        rule_result: ShortCrowdingResult,
        rule_config: ShortCrowdingConfig,
        as_of: datetime,
    ) -> SignalInvestigationOutcome:
        """准备不可变快照后逐 phase 推进，同 worker 可立即续跑故障点。"""
        candidate_observation = rule_result.candidate
        assert candidate_observation is not None
        base_snapshot = _base_signal_snapshot(features, rule_result, rule_config, as_of)
        candidate = SignalCandidate(
            rule_version=rule_result.rule_version,
            window_start=rule_result.window_start,
            window_end=rule_result.window_end,
            summary=candidate_observation.summary,
            score=_condition_score(rule_result),
            snapshot=base_snapshot,
            instrument=cast(Literal["BTC-USDT-SWAP"], rule_result.instrument),
        )
        claimed = await self._claim_existing_attempt(
            candidate_key=rule_result.idempotency_key,
            expected_snapshot=base_snapshot,
        )
        if isinstance(claimed, SignalInvestigationOutcome):
            return claimed
        if isinstance(claimed, AttemptLease):
            return await self._resume(
                lease=claimed,
                rule_result=rule_result,
                as_of=as_of,
            )
        now = datetime.now(UTC)
        async with self._session_factory() as session, session.begin():
            signal_repository = SignalRepository(session)
            signal = await signal_repository.get_or_create(
                candidate,
                idempotency_key=rule_result.idempotency_key,
            )
            signal = await signal_repository.lock_for_update(signal.id)
            existing = _existing_outcome(signal)
            if existing is not None:
                return existing
            _require_same_candidate_snapshot(signal, base_snapshot)
            attempt_repository = InvestigationAttemptRepository(session)
            attempt = await attempt_repository.find_for_update(signal.id)
            if attempt is not None:
                lease = await attempt_repository.claim(
                    signal_id=signal.id,
                    owner=self._worker_id,
                    now=now,
                    lease_expires_at=self._lease_deadline(),
                )
                if lease is None:
                    return _pending_outcome(signal, attempt)
            else:
                observations = await MarketObservationRepository(session).list_window(
                    instrument=features.instrument,
                    window_start=features.window_start,
                    window_end=features.window_end,
                    as_of=as_of,
                )
                rebuilt_features = _rebuild_features(observations, features, as_of)
                feature_snapshot = _feature_snapshot(rebuilt_features)
                observation_input_hash = _content_hash(
                    tuple(_observation_payload(row) for row in observations)
                )
                await DerivedFeatureRepository(session).get_or_create(
                    instrument=features.instrument,
                    feature_type="FEATURE_SET",
                    formula_version=features.formula_version,
                    window_start=features.window_start,
                    window_end=features.window_end,
                    numeric_value=float(features.oi_change_pct),
                    unit="COMPOSITE",
                    input_hash=observation_input_hash,
                    snapshot=feature_snapshot,
                )
                evidence_plan, request = _build_evidence_plan(
                    observations,
                    features,
                    rule_result,
                    rule_config,
                    (),
                    as_of,
                    observation_input_hash,
                )
                if SignalStatus(signal.status) is SignalStatus.CANDIDATE:
                    await signal_repository.transition_status(
                        signal, SignalStatus.INVESTIGATING
                    )
                attempt = await attempt_repository.get_or_create(
                    signal_id=signal.id,
                    attempt_key=rule_result.idempotency_key,
                    request_snapshot=cast(
                        dict[str, JsonValue], request.model_dump(mode="json")
                    ),
                    evidence_plan=evidence_plan,
                    lease_owner=self._worker_id,
                    lease_expires_at=self._lease_deadline(),
                )
                lease = AttemptLease(
                    attempt_id=attempt.id,
                    signal_id=signal.id,
                    owner=self._worker_id,
                    epoch=attempt.lease_epoch,
                )

        return await self._resume(
            lease=lease,
            rule_result=rule_result,
            as_of=as_of,
        )

    async def _resume(
        self,
        *,
        lease: AttemptLease,
        rule_result: ShortCrowdingResult,
        as_of: datetime,
    ) -> SignalInvestigationOutcome:
        """依据已提交 phase 重放下一步；完成模型后永不再次调用模型。"""
        signal_id = lease.signal_id
        while True:
            attempt = await self._read_attempt(signal_id)
            phase = InvestigationPhase(attempt.phase)
            if phase is InvestigationPhase.PREPARED:
                try:
                    raw_contexts = await self._run_external(
                        lease,
                        phase,
                        lambda: self._context_source.load_context(
                            candidate_key=rule_result.idempotency_key,
                            instrument=rule_result.instrument,
                            as_of=as_of,
                        ),
                        timeout_seconds=self._context_timeout_seconds,
                    )
                except LeaseLost:
                    raise
                except Exception as error:  # noqa: BLE001 - Context 来源故障可恢复
                    return await self._mark_pending(lease, phase, error)
                try:
                    contexts = tuple(
                        ContextEvidence.model_validate(item.model_dump(mode="python"))
                        for item in raw_contexts
                    )
                    if any(item.occurred_at > as_of for item in contexts):
                        raise ValueError("上下文证据不能晚于 as_of")
                    context_plan = _build_context_plan(contexts)
                    combined_plan = _combine_evidence_plans(
                        attempt.evidence_plan, context_plan
                    )
                    request = _request_from_plan(
                        rule_result.idempotency_key,
                        as_of,
                        combined_plan,
                    )
                except LeaseLost:
                    raise
                except Exception:  # noqa: BLE001 - 不可信 Context 计划失败统一安全分类
                    return await self._mark_pending(
                        lease,
                        phase,
                        ContextPreparationError(
                            "Context 规范化或 allowlist 计划校验失败"
                        ),
                    )
                self._fault_injector("AFTER_CONTEXT_RESPONSE")
                async with self._session_factory() as session, session.begin():
                    repository = InvestigationAttemptRepository(session)
                    await repository.advance_fenced(
                        lease,
                        expected_phase=phase,
                        target=InvestigationPhase.CONTEXT_READY,
                        updates={
                            "context_snapshot": context_plan,
                            "model_request_snapshot": cast(
                                dict[str, object], request.model_dump(mode="json")
                            ),
                            "last_error_type": None,
                        },
                        lease_expires_at=self._lease_deadline(),
                    )
                self._fault_injector("AFTER_CONTEXT_COMMIT")
                continue

            if phase is InvestigationPhase.CONTEXT_READY:
                if attempt.context_snapshot is None:
                    raise RuntimeError("CONTEXT_READY 缺少 context snapshot")
                combined_plan = _combine_evidence_plans(
                    attempt.evidence_plan, attempt.context_snapshot
                )
                try:
                    refs = await self._run_external(
                        lease,
                        phase,
                        lambda: asyncio.to_thread(
                            _record_evidence_plan,
                            self._evidence,
                            combined_plan,
                        ),
                        timeout_seconds=self._semantica_timeout_seconds,
                        settle_before_exit=True,
                    )
                except LeaseLost:
                    raise
                except Exception as error:  # noqa: BLE001 - 暂态证据写失败可恢复
                    return await self._mark_pending(lease, phase, error)
                async with self._session_factory() as session, session.begin():
                    repository = InvestigationAttemptRepository(session)
                    evidence_refs = EvidenceRefRepository(session)
                    for ref in refs:
                        await evidence_refs.get_or_create(signal_id, ref)
                    await repository.advance_fenced(
                        lease,
                        expected_phase=phase,
                        target=InvestigationPhase.EVIDENCE_READY,
                        updates={"last_error_type": None},
                        lease_expires_at=self._lease_deadline(),
                    )
                continue

            if phase is InvestigationPhase.EVIDENCE_READY:
                if attempt.model_request_snapshot is None or attempt.context_snapshot is None:
                    raise RuntimeError("EVIDENCE_READY 缺少模型请求或 context snapshot")
                request = InvestigationRequest.model_validate(
                    attempt.model_request_snapshot
                )
                try:
                    result = await self._run_external(
                        lease,
                        phase,
                        lambda: self._investigator.investigate(request),
                        timeout_seconds=self._model_timeout_seconds,
                    )
                except LeaseLost:
                    raise
                except Exception as error:  # noqa: BLE001 - 非业务模型失败可恢复
                    return await self._mark_pending(lease, phase, error)
                combined_plan = _combine_evidence_plans(
                    attempt.evidence_plan, attempt.context_snapshot
                )
                refs = _refs_from_plan(combined_plan)
                used_refs = _used_refs(result, request, refs)
                candidate_ref = _candidate_ref_from_plan(combined_plan)
                decision = _evidence_decision(
                    rule_result, result, used_refs, as_of
                )
                payload = _decision_payload(decision, candidate_ref, used_refs)
                async with self._session_factory() as session, session.begin():
                    repository = InvestigationAttemptRepository(session)
                    await repository.advance_fenced(
                        lease,
                        expected_phase=phase,
                        target=InvestigationPhase.MODEL_COMPLETED,
                        updates={
                            "validated_result": cast(
                            dict[str, object], result.model_dump(mode="json")
                            ),
                            "decision_payload": cast(dict[str, object], payload),
                            "model_completed_at": datetime.now(UTC),
                            "last_error_type": None,
                        },
                        lease_expires_at=self._lease_deadline(),
                    )
                self._fault_injector("AFTER_MODEL_COMMIT")
                continue

            if phase is InvestigationPhase.MODEL_COMPLETED:
                if attempt.decision_payload is None:
                    raise RuntimeError("MODEL_COMPLETED 缺少 decision outbox")
                decision, parent_ref, used_refs = _decision_from_payload(
                    attempt.decision_payload
                )
                try:
                    decision_ref = await self._run_external(
                        lease,
                        phase,
                        lambda: asyncio.to_thread(
                            _record_decision_and_flush,
                            self._evidence,
                            decision,
                            parent_ref,
                            used_refs,
                        ),
                        timeout_seconds=self._semantica_timeout_seconds,
                        settle_before_exit=True,
                    )
                except LeaseLost:
                    raise
                except Exception as error:  # noqa: BLE001 - Semantica 暂态失败保持 pending
                    return await self._mark_pending(lease, phase, error)
                self._fault_injector("AFTER_SEMANTICA_WRITE")
                async with self._session_factory() as session, session.begin():
                    repository = InvestigationAttemptRepository(session)
                    await EvidenceRefRepository(session).get_or_create(
                        signal_id, decision_ref
                    )
                    await repository.advance_fenced(
                        lease,
                        expected_phase=phase,
                        target=InvestigationPhase.DECISION_RECORDED,
                        updates={
                            "decision_ref": cast(
                                dict[str, object], _ref_payload(decision_ref)
                            ),
                            "semantica_completed_at": datetime.now(UTC),
                            "last_error_type": None,
                        },
                        lease_expires_at=self._lease_deadline(),
                    )
                continue

            if phase is InvestigationPhase.DECISION_RECORDED:
                if attempt.validated_result is None or attempt.decision_ref is None:
                    raise RuntimeError("DECISION_RECORDED 缺少结果或 decision ref")
                result = InvestigationResult.model_validate(attempt.validated_result)
                decision_ref = _ref_from_payload(attempt.decision_ref)
                async with self._session_factory() as session, session.begin():
                    signal_repository = SignalRepository(session)
                    signal = await signal_repository.lock_for_update(signal_id)
                    existing = _existing_outcome(signal)
                    if existing is not None:
                        return existing
                    repository = InvestigationAttemptRepository(session)
                    await repository.advance_fenced(
                        lease,
                        expected_phase=phase,
                        target=InvestigationPhase.FINALIZED,
                        updates={"finalized_at": datetime.now(UTC)},
                        release_lease=True,
                    )
                    outcome = await _finish(
                        signal_repository, signal, result, decision_ref
                    )
                    self._fault_injector("BEFORE_FINAL_COMMIT")
                return outcome

            if phase is InvestigationPhase.FINALIZED:
                async with self._session_factory() as session:
                    signal = await SignalRepository(session).lock_for_update(signal_id)
                    existing = _existing_outcome(signal)
                    if existing is None:
                        raise RuntimeError("FINALIZED attempt 对应信号不是终态")
                    return existing

    async def _read_attempt(self, signal_id: UUID) -> InvestigationAttemptRecord:
        """用独立只读会话取得下一 phase 的已提交快照。"""
        async with self._session_factory() as session:
            return await InvestigationAttemptRepository(session).lock_for_update(
                signal_id
            )

    async def _claim_existing_attempt(
        self,
        *,
        candidate_key: str,
        expected_snapshot: Mapping[str, JsonValue],
    ) -> SignalInvestigationOutcome | AttemptLease | None:
        """优先恢复已固化 attempt，避免重试再次依赖 ContextSource。"""
        now = datetime.now(UTC)
        async with self._session_factory() as session, session.begin():
            signal_repository = SignalRepository(session)
            found = await signal_repository.find_by_idempotency_key(candidate_key)
            if found is None:
                return None
            signal = await signal_repository.lock_for_update(found.id)
            existing = _existing_outcome(signal)
            if existing is not None:
                return existing
            _require_same_candidate_snapshot(signal, expected_snapshot)
            repository = InvestigationAttemptRepository(session)
            attempt = await repository.find_for_update(signal.id)
            if attempt is None:
                return None
            lease = await repository.claim(
                signal_id=signal.id,
                owner=self._worker_id,
                now=now,
                lease_expires_at=self._lease_deadline(),
            )
            if lease is None:
                return _pending_outcome(signal, attempt)
            return lease

    async def _mark_pending(
        self,
        lease: AttemptLease,
        phase: InvestigationPhase,
        error: Exception,
    ) -> SignalInvestigationOutcome:
        """记录暂态错误并释放租约，信号继续保持 INVESTIGATING。"""
        async with self._session_factory() as session, session.begin():
            repository = InvestigationAttemptRepository(session)
            await repository.release_fenced(
                lease,
                expected_phase=phase,
                error_type=type(error).__name__,
            )
            attempt = await repository.lock_for_update(lease.signal_id)
            signal = await SignalRepository(session).lock_for_update(lease.signal_id)
            return _pending_outcome(signal, attempt)

    async def _renew_lease(
        self,
        lease: AttemptLease,
        phase: InvestigationPhase,
    ) -> None:
        """使用独立短会话续租，旧 epoch 无法刷新接管者的租约。"""
        async with self._session_factory() as session, session.begin():
            await InvestigationAttemptRepository(session).renew_fenced(
                lease,
                expected_phase=phase,
                lease_expires_at=self._lease_deadline(),
            )

    async def _run_external(
        self,
        lease: AttemptLease,
        phase: InvestigationPhase,
        operation: Callable[[], Awaitable[_ExternalResult]],
        *,
        timeout_seconds: float,
        settle_before_exit: bool = False,
    ) -> _ExternalResult:
        """在外部调用期间心跳续租，并为同步证据副作用提供 settle fencing。"""
        # preflight 必须先于 operation coroutine/task 创建：旧 epoch 即使尚未到
        # 周期 heartbeat，也绝不能触发一次 Context/Model/Semantica 副作用。
        await self._renew_lease(lease, phase)

        async def invoke() -> _ExternalResult:
            return await operation()

        async def heartbeat() -> None:
            interval = max(0.01, self._lease_seconds / 3)
            while True:
                await asyncio.sleep(interval)
                await self._renew_lease(lease, phase)

        operation_task = asyncio.create_task(invoke())
        # asyncio.to_thread 无法被取消；这类 Semantica 边界即使在故障注入测试中
        # 关闭了普通 heartbeat，也必须强制续租直到同步线程真正 settle。
        heartbeat_required = self._heartbeat_enabled or settle_before_exit
        heartbeat_task = asyncio.create_task(heartbeat()) if heartbeat_required else None
        if settle_before_exit:
            return await self._wait_for_settled_external(
                lease=lease,
                phase=phase,
                operation_task=operation_task,
                heartbeat_task=heartbeat_task,
                timeout_seconds=timeout_seconds,
            )
        try:
            async with asyncio.timeout(timeout_seconds):
                if heartbeat_task is None:
                    return await operation_task
                done, _ = await asyncio.wait(
                    {operation_task, heartbeat_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if heartbeat_task in done:
                    await heartbeat_task
                    raise RuntimeError("租约心跳意外停止")  # pragma: no cover
                return await operation_task
        finally:
            operation_task.cancel()
            if heartbeat_task is not None:
                heartbeat_task.cancel()
            await asyncio.gather(
                operation_task,
                *(task for task in (heartbeat_task,) if task is not None),
                return_exceptions=True,
            )

    async def _wait_for_settled_external(
        self,
        *,
        lease: AttemptLease,
        phase: InvestigationPhase,
        operation_task: asyncio.Task[_ExternalResult],
        heartbeat_task: asyncio.Task[None] | None,
        timeout_seconds: float,
    ) -> _ExternalResult:
        """同步线程不可取消；超时或取消后持续续租，直到底层调用真正结束。"""
        watched: set[asyncio.Task[object]] = {cast(asyncio.Task[object], operation_task)}
        if heartbeat_task is not None:
            watched.add(cast(asyncio.Task[object], heartbeat_task))
        try:
            done, _ = await asyncio.wait(
                watched,
                timeout=timeout_seconds,
                return_when=asyncio.FIRST_COMPLETED,
            )
        except asyncio.CancelledError:
            await self._settle_external(operation_task, heartbeat_task)
            await self._release_cancelled_lease(lease, phase)
            raise

        if operation_task in done:
            await self._stop_heartbeat(heartbeat_task)
            return await operation_task
        if heartbeat_task is not None and heartbeat_task in done:
            # lease 心跳失败时仍不能让正在运行的同步线程越过 fencing 边界。
            await self._settle_external(operation_task, heartbeat_task)
            await heartbeat_task  # pragma: no cover - 必然抛出心跳异常
            raise RuntimeError("租约 heartbeat 意外正常结束")  # pragma: no cover

        try:
            await self._settle_external(operation_task, heartbeat_task)
        except asyncio.CancelledError:
            await self._release_cancelled_lease(lease, phase)
            raise
        raise TimeoutError(f"外部调用超过 {timeout_seconds} 秒")

    async def _settle_external(
        self,
        operation_task: asyncio.Task[_ExternalResult],
        heartbeat_task: asyncio.Task[None] | None,
    ) -> None:
        """屏蔽等待者取消，直到不可取消的同步调用 settle，再停止 heartbeat。"""
        cancelled = False
        while not operation_task.done():
            try:
                await asyncio.shield(operation_task)
            except asyncio.CancelledError:
                cancelled = True
                continue
            except Exception:  # noqa: BLE001 - settle 只负责确认线程已经结束
                break
        await self._stop_heartbeat(heartbeat_task)
        # 读取异常可避免后台 task 产生“异常未检索”告警；恢复阶段会幂等对账。
        if operation_task.done() and not operation_task.cancelled():
            operation_task.exception()
        if cancelled:
            raise asyncio.CancelledError

    @staticmethod
    async def _stop_heartbeat(heartbeat_task: asyncio.Task[None] | None) -> None:
        """仅在同步副作用 settle 后停止并回收续租任务。"""
        if heartbeat_task is None:
            return
        heartbeat_task.cancel()
        await asyncio.gather(heartbeat_task, return_exceptions=True)

    async def _release_cancelled_lease(
        self,
        lease: AttemptLease,
        phase: InvestigationPhase,
    ) -> None:
        """同步副作用 settle 后把取消记录为可恢复 pending，再释放当前 fence。"""
        try:
            async with self._session_factory() as session, session.begin():
                await InvestigationAttemptRepository(session).release_fenced(
                    lease,
                    expected_phase=phase,
                    error_type="CancelledError",
                )
        except LeaseLost:
            logger.warning(
                "取消后的调查租约已被接管：signal_id=%s epoch=%s",
                lease.signal_id,
                lease.epoch,
            )

    def _lease_deadline(self) -> datetime:
        """生成本 worker 下一次必须心跳前的 UTC 租约截止时间。"""
        return datetime.now(UTC) + timedelta(seconds=self._lease_seconds)


def _build_evidence_plan(
    observations: Sequence[MarketObservationRecord],
    features: FeatureResult,
    rule_result: ShortCrowdingResult,
    rule_config: ShortCrowdingConfig,
    contexts: Sequence[ContextEvidence],
    as_of: datetime,
    observation_input_hash: str,
) -> tuple[dict[str, JsonValue], InvestigationRequest]:
    """在首个短事务内固化所有实体、稳定 ID 和模型白名单请求。"""
    entries: list[dict[str, JsonValue]] = []
    items: list[EvidencePackageItem] = []
    observation_refs: list[EvidenceRef] = []
    for row in observations:
        metadata = _observation_payload(row)
        observation = EvidenceObservation(
            external_id=f"postgresql:market-observation:{row.id}",
            observed_at=row.observed_at,
            source="postgresql:market_observations",
            content_hash=_content_hash(metadata),
            metadata=metadata,
        )
        ref = make_evidence_ref(
            EvidenceKind.OBSERVATION,
            observation.external_id,
            observation.observed_at,
            observation.content_hash,
        )
        observation_refs.append(ref)
        entries.append(
            _planned_entry(
                "Observation",
                {
                    "external_id": observation.external_id,
                    "occurred_at": observation.observed_at.isoformat(),
                    "source": observation.source,
                    "content_hash": observation.content_hash,
                    "metadata": metadata,
                },
                ref,
                _observation_fact(row),
                "CONFIRMED",
                (),
            )
        )
        items.append(_package_item_from_plan(entries[-1]))

    feature_snapshot = _feature_snapshot(features)
    feature = EvidenceFeature(
        external_id=(
            f"feature-set:{features.instrument}:{features.formula_version}:"
            f"{features.window_start.isoformat()}"
        ),
        calculated_at=as_of,
        feature_type="FEATURE_SET",
        content_hash=_content_hash(
            {"input_hash": observation_input_hash, "snapshot": feature_snapshot}
        ),
        metadata=feature_snapshot,
    )
    feature_ref = make_evidence_ref(
        EvidenceKind.DERIVED_FEATURE,
        feature.external_id,
        feature.calculated_at,
        feature.content_hash,
    )
    entries.append(
        _planned_entry(
            "DerivedFeature",
            {
                "external_id": feature.external_id,
                "occurred_at": feature.calculated_at.isoformat(),
                "feature_type": feature.feature_type,
                "content_hash": feature.content_hash,
                "metadata": feature_snapshot,
            },
            feature_ref,
            _feature_fact(features),
            "CONFIRMED",
            observation_refs,
        )
    )
    items.append(_package_item_from_plan(entries[-1]))

    condition_refs: list[EvidenceRef] = []
    for index, condition in enumerate(rule_result.conditions):
        condition_snapshot = _condition_snapshot(condition)
        evidence_condition = EvidenceRuleCondition(
            external_id=(
                f"rule-condition:{rule_result.idempotency_key}:{index}:{condition.name}"
            ),
            evaluated_at=as_of,
            name=condition.name,
            passed=condition.passed,
            content_hash=_content_hash(condition_snapshot),
            metadata=condition_snapshot,
        )
        condition_ref = make_evidence_ref(
            EvidenceKind.RULE_CONDITION,
            evidence_condition.external_id,
            evidence_condition.evaluated_at,
            evidence_condition.content_hash,
        )
        condition_refs.append(condition_ref)
        entries.append(
            _planned_entry(
                "RuleCondition",
                {
                    "external_id": evidence_condition.external_id,
                    "occurred_at": evidence_condition.evaluated_at.isoformat(),
                    "name": evidence_condition.name,
                    "passed": evidence_condition.passed,
                    "content_hash": evidence_condition.content_hash,
                    "metadata": condition_snapshot,
                },
                condition_ref,
                _condition_fact(condition),
                "SUPPORTING" if condition.passed else "COUNTER",
                (feature_ref,),
            )
        )
        items.append(_package_item_from_plan(entries[-1]))

    rule_snapshot = _rule_snapshot(rule_result, rule_config)
    candidate = EvidenceSignalCandidate(
        external_id=f"signal-candidate:{rule_result.idempotency_key}",
        created_at=as_of,
        rule_version=rule_result.rule_version,
        content_hash=_content_hash(rule_snapshot),
        metadata=rule_snapshot,
    )
    candidate_ref = make_evidence_ref(
        EvidenceKind.SIGNAL_CANDIDATE,
        candidate.external_id,
        candidate.created_at,
        candidate.content_hash,
    )
    entries.append(
        _planned_entry(
            "SignalCandidate",
            {
                "external_id": candidate.external_id,
                "occurred_at": candidate.created_at.isoformat(),
                "rule_version": candidate.rule_version,
                "content_hash": candidate.content_hash,
                "metadata": rule_snapshot,
            },
            candidate_ref,
            _candidate_fact(rule_result),
            "SUPPORTING",
            (feature_ref, *condition_refs),
        )
    )
    items.append(_package_item_from_plan(entries[-1]))

    for context in contexts:
        context_payload: dict[str, JsonValue] = {
            "source": context.source,
            "fact": context.fact,
            "role": context.role,
            "metadata": context.metadata,
        }
        observation = EvidenceObservation(
            external_id=f"context:{context.source}:{context.external_id}",
            observed_at=context.occurred_at,
            source=context.source,
            content_hash=_content_hash(context_payload),
            metadata=context_payload,
        )
        ref = make_evidence_ref(
            EvidenceKind.OBSERVATION,
            observation.external_id,
            observation.observed_at,
            observation.content_hash,
        )
        entries.append(
            _planned_entry(
                "Observation",
                {
                    "external_id": observation.external_id,
                    "occurred_at": observation.observed_at.isoformat(),
                    "source": observation.source,
                    "content_hash": observation.content_hash,
                    "metadata": context_payload,
                },
                ref,
                context.fact,
                context.role,
                (),
            )
        )
        items.append(_package_item_from_plan(entries[-1]))

    request = InvestigationRequest(
        candidate_key=rule_result.idempotency_key,
        as_of=as_of,
        evidence_package=tuple(items),
    )
    return cast(
        dict[str, JsonValue], {"version": 1, "entries": entries}
    ), request


def _build_context_plan(
    contexts: Sequence[ContextEvidence],
) -> dict[str, JsonValue]:
    """把 ContextSource 返回值固化为独立不可变计划，恢复时不再调用来源。"""
    entries: list[dict[str, JsonValue]] = []
    for context in contexts:
        context_payload: dict[str, JsonValue] = {
            "source": context.source,
            "fact": context.fact,
            "role": context.role,
            "metadata": context.metadata,
        }
        observation = EvidenceObservation(
            external_id=f"context:{context.source}:{context.external_id}",
            observed_at=context.occurred_at,
            source=context.source,
            content_hash=_content_hash(context_payload),
            metadata=context_payload,
        )
        ref = make_evidence_ref(
            EvidenceKind.OBSERVATION,
            observation.external_id,
            observation.observed_at,
            observation.content_hash,
        )
        entries.append(
            _planned_entry(
                "Observation",
                {
                    "external_id": observation.external_id,
                    "occurred_at": observation.observed_at.isoformat(),
                    "source": observation.source,
                    "content_hash": observation.content_hash,
                    "metadata": context_payload,
                },
                ref,
                context.fact,
                context.role,
                (),
            )
        )
    return cast(dict[str, JsonValue], {"version": 1, "entries": entries})


def _combine_evidence_plans(
    base_plan: Mapping[str, object],
    context_plan: Mapping[str, object],
) -> dict[str, JsonValue]:
    """按 base→context 的稳定顺序组合两个已提交计划，不修改任一快照。"""
    entries = [
        *(_plan_entries(base_plan)),
        *(_plan_entries(context_plan, allow_empty=True)),
    ]
    return cast(dict[str, JsonValue], {"version": 1, "entries": entries})


def _request_from_plan(
    candidate_key: str,
    as_of: datetime,
    plan: Mapping[str, object],
) -> InvestigationRequest:
    """仅从持久化 evidence plan 确定性重建模型 allowlist 请求。"""
    return InvestigationRequest(
        candidate_key=candidate_key,
        as_of=as_of,
        evidence_package=tuple(
            _package_item_from_plan(cast(Mapping[str, JsonValue], entry))
            for entry in _plan_entries(plan)
        ),
    )


def _planned_entry(
    kind: str,
    domain: Mapping[str, JsonValue],
    ref: EvidenceRef,
    fact: str,
    role: str,
    source_refs: Sequence[EvidenceRef],
) -> dict[str, JsonValue]:
    """生成同时驱动 Semantica 重放与白名单构建的不可变条目。"""
    return {
        "kind": kind,
        "domain": dict(domain),
        "ref": _ref_payload(ref),
        "fact": fact,
        "role": role,
        "source_refs": [_ref_payload(item) for item in source_refs],
    }


def _package_item_from_plan(entry: Mapping[str, JsonValue]) -> EvidencePackageItem:
    """从已固化计划生成模型条目，避免模型请求与 outbox ID 漂移。"""
    ref = _ref_from_payload(cast(Mapping[str, object], entry["ref"]))
    return EvidencePackageItem.model_validate(
        {
            "evidence_ref": ref.entity_id,
            "evidence_kind": entry["kind"],
            "occurred_at": ref.occurred_at,
            "content_hash": ref.content_hash,
            "fact": entry["fact"],
            "role": entry["role"],
        }
    )


def _plan_entries(
    plan: Mapping[str, object],
    *,
    allow_empty: bool = False,
) -> tuple[dict[str, object], ...]:
    """收紧数据库 JSONB 计划形状，不接受部分或非对象条目。"""
    raw_entries = plan.get("entries")
    if not isinstance(raw_entries, list) or (not raw_entries and not allow_empty):
        raise RuntimeError("evidence_plan 缺少 entries")
    if any(not isinstance(item, dict) for item in raw_entries):
        raise RuntimeError("evidence_plan entry 必须是对象")
    return tuple(cast(dict[str, object], item) for item in raw_entries)


def _refs_from_plan(plan: Mapping[str, object]) -> tuple[EvidenceRef, ...]:
    """按固化顺序恢复全部稳定引用。"""
    return tuple(
        _ref_from_payload(cast(Mapping[str, object], entry["ref"]))
        for entry in _plan_entries(plan)
    )


def _candidate_ref_from_plan(plan: Mapping[str, object]) -> EvidenceRef:
    """恢复唯一 SignalCandidate 父实体。"""
    candidates = [
        _ref_from_payload(cast(Mapping[str, object], entry["ref"]))
        for entry in _plan_entries(plan)
        if entry.get("kind") == "SignalCandidate"
    ]
    if len(candidates) != 1:
        raise RuntimeError("evidence_plan 必须恰有一个 SignalCandidate")
    return candidates[0]


def _record_evidence_plan(
    evidence: EvidencePort,
    plan: Mapping[str, object],
) -> tuple[EvidenceRef, ...]:
    """按依赖顺序幂等重放实体；返回值必须与首事务预计算 ID 完全一致。"""
    recorded: list[EvidenceRef] = []
    for entry in _plan_entries(plan):
        domain = cast(Mapping[str, object], entry["domain"])
        planned_ref = _ref_from_payload(cast(Mapping[str, object], entry["ref"]))
        source_refs = tuple(
            _ref_from_payload(cast(Mapping[str, object], item))
            for item in cast(list[object], entry.get("source_refs", []))
        )
        kind = str(entry["kind"])
        if kind == "Observation":
            actual_ref = evidence.record_observation(
                EvidenceObservation(
                    external_id=str(domain["external_id"]),
                    observed_at=datetime.fromisoformat(str(domain["occurred_at"])),
                    source=str(domain["source"]),
                    content_hash=str(domain["content_hash"]),
                    metadata=cast(Mapping[str, JsonValue], domain["metadata"]),
                )
            )
        elif kind == "DerivedFeature":
            actual_ref = evidence.record_derivation(
                EvidenceFeature(
                    external_id=str(domain["external_id"]),
                    calculated_at=datetime.fromisoformat(str(domain["occurred_at"])),
                    feature_type=str(domain["feature_type"]),
                    content_hash=str(domain["content_hash"]),
                    metadata=cast(Mapping[str, JsonValue], domain["metadata"]),
                ),
                source_refs,
            )
        elif kind == "RuleCondition":
            actual_ref = evidence.record_rule_condition(
                EvidenceRuleCondition(
                    external_id=str(domain["external_id"]),
                    evaluated_at=datetime.fromisoformat(str(domain["occurred_at"])),
                    name=str(domain["name"]),
                    passed=bool(domain["passed"]),
                    content_hash=str(domain["content_hash"]),
                    metadata=cast(Mapping[str, JsonValue], domain["metadata"]),
                ),
                source_refs[0],
            )
        elif kind == "SignalCandidate":
            actual_ref = evidence.record_candidate(
                EvidenceSignalCandidate(
                    external_id=str(domain["external_id"]),
                    created_at=datetime.fromisoformat(str(domain["occurred_at"])),
                    rule_version=str(domain["rule_version"]),
                    content_hash=str(domain["content_hash"]),
                    metadata=cast(Mapping[str, JsonValue], domain["metadata"]),
                ),
                source_refs[0],
                source_refs[1:],
            )
        else:  # pragma: no cover - JSONB 受首事务构造约束
            raise RuntimeError(f"未知 evidence_plan kind：{kind}")
        if actual_ref != planned_ref:
            raise RuntimeError(f"EvidencePort 返回了非计划稳定引用：{planned_ref.entity_id}")
        recorded.append(actual_ref)
    return tuple(recorded)


def _record_decision_and_flush(
    evidence: EvidencePort,
    decision: EvidenceDecision,
    parent_ref: EvidenceRef,
    used_refs: Sequence[EvidenceRef],
) -> EvidenceRef:
    """用稳定 outbox 内容幂等写决定，并把显式 flush 纳入同一重放边界。"""
    ref = evidence.record_decision(decision, parent_ref, used_refs)
    evidence.flush()
    return ref


def _decision_payload(
    decision: EvidenceDecision,
    parent_ref: EvidenceRef,
    used_refs: Sequence[EvidenceRef],
) -> dict[str, JsonValue]:
    """形成 PG outbox 的稳定决策内容与显式父/使用引用。"""
    return {
        "decision": {
            "external_id": decision.external_id,
            "decided_at": decision.decided_at.isoformat(),
            "outcome": decision.outcome,
            "reasoning": decision.reasoning,
            "content_hash": decision.content_hash,
            "confidence": decision.confidence,
            "metadata": dict(decision.metadata),
        },
        "parent_ref": _ref_payload(parent_ref),
        "used_refs": [_ref_payload(item) for item in used_refs],
    }


def _decision_from_payload(
    payload: Mapping[str, object],
) -> tuple[EvidenceDecision, EvidenceRef, tuple[EvidenceRef, ...]]:
    """从已提交 outbox 恢复决定，重试不得重新生成内容或 ID。"""
    raw_decision = cast(Mapping[str, object], payload["decision"])
    decision = EvidenceDecision(
        external_id=str(raw_decision["external_id"]),
        decided_at=datetime.fromisoformat(str(raw_decision["decided_at"])),
        outcome=str(raw_decision["outcome"]),
        reasoning=str(raw_decision["reasoning"]),
        content_hash=str(raw_decision["content_hash"]),
        confidence=float(cast(float | int | str, raw_decision["confidence"])),
        metadata=cast(Mapping[str, JsonValue], raw_decision["metadata"]),
    )
    parent_ref = _ref_from_payload(
        cast(Mapping[str, object], payload["parent_ref"])
    )
    used_refs = tuple(
        _ref_from_payload(cast(Mapping[str, object], item))
        for item in cast(list[object], payload["used_refs"])
    )
    return decision, parent_ref, used_refs


def _pending_outcome(
    signal: SignalRecord,
    attempt: InvestigationAttemptRecord,
) -> SignalInvestigationOutcome:
    """返回可重试状态，不把基础设施暂态失败伪装成业务 INCONCLUSIVE。"""
    result = (
        InvestigationResult.model_validate(attempt.validated_result)
        if attempt.validated_result is not None
        else None
    )
    decision_ref = (
        _ref_from_payload(attempt.decision_ref)
        if attempt.decision_ref is not None
        else None
    )
    return SignalInvestigationOutcome(
        signal_id=signal.id,
        status=SignalStatus.INVESTIGATING,
        result=result,
        decision_ref=decision_ref,
        pending=True,
    )


def _validate_inputs(
    features: FeatureResult,
    rule_result: ShortCrowdingResult,
    rule_config: ShortCrowdingConfig,
    as_of: datetime,
) -> None:
    """拒绝非 UTC、未命中、版本漂移或不同窗口的候选材料。"""
    if as_of.tzinfo is None or as_of.utcoffset() != UTC.utcoffset(as_of):
        raise ValueError("as_of 必须使用 UTC")
    if not rule_result.matched or rule_result.candidate is None:
        raise ValueError("只有已命中的规则候选可以进入调查")
    if rule_result.rule_version != rule_config.version:
        raise ValueError("规则结果与配置版本不一致")
    if rule_result.instrument != features.instrument:
        raise ValueError("规则结果与特征标的不一致")
    if (
        rule_result.window_start != features.window_start
        or rule_result.window_end != features.window_end
    ):
        raise ValueError("规则结果与特征窗口不一致")


def _rebuild_features(
    rows: Sequence[MarketObservationRecord],
    expected: FeatureResult,
    as_of: datetime,
) -> FeatureResult:
    """从真实数据库槽重建 MarketSnapshot，并要求与上游纯函数结果逐字段一致。"""
    grouped: dict[datetime, dict[str, MarketObservationRecord]] = defaultdict(dict)
    for row in rows:
        slot = row.collection_slot_at
        if row.kind in grouped[slot]:
            raise FeatureCalculationError(f"WINDOW_SLOT_DUPLICATE_KIND: {row.kind}")
        grouped[slot][row.kind] = row
    snapshots: list[MarketSnapshot] = []
    required_kinds = {"PRICE", "VOLUME_24H", "OPEN_INTEREST", "FUNDING_RATE"}
    for slot, values in sorted(grouped.items()):
        if set(values) != required_kinds:
            missing = ",".join(sorted(required_kinds.difference(values)))
            raise FeatureCalculationError(f"MISSING_DATA: slot={slot.isoformat()}:{missing}")
        price = values["PRICE"]
        volume = values["VOLUME_24H"]
        open_interest = values["OPEN_INTEREST"]
        funding = values["FUNDING_RATE"]
        if any(
            row.numeric_value is None
            for row in (price, volume, open_interest, funding)
        ):
            raise FeatureCalculationError("MISSING_DATA: observation numeric_value 为空")
        assert price.numeric_value is not None
        assert volume.numeric_value is not None
        assert open_interest.numeric_value is not None
        assert funding.numeric_value is not None
        snapshots.append(
            MarketSnapshot(
                instrument=expected.instrument,
                price=price.numeric_value,
                volume_24h=volume.numeric_value,
                open_interest=open_interest.numeric_value,
                funding_rate=funding.numeric_value,
                price_observed_at=price.observed_at,
                volume_observed_at=volume.observed_at,
                open_interest_observed_at=open_interest.observed_at,
                funding_observed_at=funding.observed_at,
                collection_slot_at=slot,
            )
        )
    rebuilt = FeatureEngine(expected.formula_version).calculate(
        FeatureWindow(
            window_start=expected.window_start,
            window_end=expected.window_end,
            snapshots=tuple(snapshots),
            instrument=expected.instrument,
        ),
        as_of,
    )
    if rebuilt != expected:
        raise ValueError("数据库 observation 重建的 FeatureResult 与候选输入不一致")
    return rebuilt


def _used_refs(
    result: InvestigationResult,
    request: InvestigationRequest,
    refs: Sequence[EvidenceRef],
) -> tuple[EvidenceRef, ...]:
    """按证据包顺序解析模型实际引用；无引用失败结果保底使用候选实体。"""
    cited_ids = {
        evidence_ref
        for claim in (
            *result.confirmed_facts,
            *result.supporting_evidence,
            *result.counter_evidence,
        )
        for evidence_ref in claim.evidence_refs
    }
    by_id = {ref.entity_id: ref for ref in refs}
    ordered = tuple(
        by_id[item.evidence_ref]
        for item in request.evidence_package
        if item.evidence_ref in cited_ids
    )
    if ordered:
        return ordered
    candidate_refs = tuple(
        ref for ref in refs if ref.kind is EvidenceKind.SIGNAL_CANDIDATE
    )
    if len(candidate_refs) != 1:
        raise RuntimeError("无引用结果的保底依据缺少唯一 SignalCandidate")
    return candidate_refs


def _evidence_decision(
    rule_result: ShortCrowdingResult,
    result: InvestigationResult,
    used_refs: Sequence[EvidenceRef],
    as_of: datetime,
) -> EvidenceDecision:
    """把通过验证的结果映射为稳定且可幂等重放的 AgentDecision。"""
    result_payload = cast(dict[str, JsonValue], result.model_dump(mode="json"))
    content_hash = _content_hash(
        {
            "candidate_key": rule_result.idempotency_key,
            "result": result_payload,
            "used_refs": [ref.entity_id for ref in used_refs],
        }
    )
    return EvidenceDecision(
        external_id=f"agent-decision:{rule_result.idempotency_key}",
        decided_at=as_of,
        outcome=result.decision,
        reasoning=result.explanation,
        content_hash=content_hash,
        confidence=result.confidence,
        metadata={
            "candidate_key": rule_result.idempotency_key,
            "rule_version": rule_result.rule_version,
            "investigation_result": result_payload,
        },
        instrument="BTC-USDT-SWAP",
    )


async def _finish(
    repository: SignalRepository,
    signal: SignalRecord,
    result: InvestigationResult,
    decision_ref: EvidenceRef | None,
    *,
    failure_type: str | None = None,
) -> SignalInvestigationOutcome:
    """在决策证据已安全落盘后，才通过状态机写入对应终态。"""
    target = {
        "NOTIFY": SignalStatus.NOTIFIED,
        "SUPPRESS": SignalStatus.SUPPRESSED,
        "INCONCLUSIVE": SignalStatus.INCONCLUSIVE,
    }[result.decision]
    snapshot = cast(dict[str, JsonValue], dict(signal.snapshot))
    snapshot["investigation_result"] = cast(
        dict[str, JsonValue], result.model_dump(mode="json")
    )
    if decision_ref is not None:
        snapshot["decision_ref"] = _ref_payload(decision_ref)
    if failure_type is not None:
        snapshot["investigation_failure_type"] = failure_type
    await repository.transition_status(signal, target, snapshot=snapshot)
    return SignalInvestigationOutcome(
        signal_id=signal.id,
        status=target,
        result=result,
        decision_ref=decision_ref,
    )


def _existing_outcome(signal: SignalRecord) -> SignalInvestigationOutcome | None:
    """从终态快照读回已有结果，使重试不再调用模型或重复写证据。"""
    status = SignalStatus(signal.status)
    if status not in _TERMINAL_STATUSES:
        return None
    raw_result = signal.snapshot.get("investigation_result")
    if not isinstance(raw_result, dict):
        raise RuntimeError("终态信号缺少 investigation_result 快照")
    result = InvestigationResult.model_validate(raw_result)
    raw_ref = signal.snapshot.get("decision_ref")
    decision_ref = _ref_from_payload(raw_ref) if isinstance(raw_ref, dict) else None
    return SignalInvestigationOutcome(signal.id, status, result, decision_ref)


def _require_same_candidate_snapshot(
    signal: SignalRecord,
    expected: Mapping[str, JsonValue],
) -> None:
    """拒绝同候选键在未完成重试期间悄悄更换特征、阈值或截止时间。"""
    mismatched_keys = [
        key for key, value in expected.items() if signal.snapshot.get(key) != value
    ]
    if mismatched_keys:
        raise ValueError(
            "候选幂等键对应的既有调查输入不一致："
            + ", ".join(sorted(mismatched_keys))
        )


def _resume_inputs(
    signal: SignalRecord,
) -> tuple[FeatureResult, ShortCrowdingResult, ShortCrowdingConfig, datetime]:
    """从调查前固化的 JSON 恢复与首次调用等价的严格领域输入。"""
    snapshot = signal.snapshot
    raw_feature = snapshot.get("feature")
    raw_config = snapshot.get("rule_config")
    raw_conditions = snapshot.get("conditions")
    if (
        not isinstance(raw_feature, dict)
        or not isinstance(raw_config, dict)
        or not isinstance(raw_conditions, list)
    ):
        raise ValueError("pending 信号缺少 feature/rule_config/conditions 快照")
    as_of = _snapshot_datetime(snapshot.get("as_of"), "as_of")
    features = FeatureResult(
        formula_version=str(raw_feature["formula_version"]),
        instrument=str(raw_feature["instrument"]),
        window_start=_snapshot_datetime(raw_feature["window_start"], "window_start"),
        window_end=_snapshot_datetime(raw_feature["window_end"], "window_end"),
        latest_observed_at=_snapshot_datetime(
            raw_feature["latest_observed_at"], "latest_observed_at"
        ),
        latest_snapshot_oldest_component_at=_snapshot_datetime(
            raw_feature["latest_snapshot_oldest_component_at"],
            "latest_snapshot_oldest_component_at",
        ),
        latest_snapshot_latest_component_at=_snapshot_datetime(
            raw_feature["latest_snapshot_latest_component_at"],
            "latest_snapshot_latest_component_at",
        ),
        oi_change_pct=Decimal(str(raw_feature["oi_change_pct"])),
        price_change_pct=Decimal(str(raw_feature["price_change_pct"])),
        negative_funding_count=int(str(raw_feature["negative_funding_count"])),
        funding_sample_count=int(str(raw_feature["funding_sample_count"])),
        trailing_negative_funding_count=int(
            str(raw_feature["trailing_negative_funding_count"])
        ),
        realized_range_pct=Decimal(str(raw_feature["realized_range_pct"])),
    )
    config = ShortCrowdingConfig(
        version=str(raw_config["version"]),
        validation_status=str(raw_config["validation_status"]),
        window_minutes=int(str(raw_config["window_minutes"])),
        min_oi_change_pct=Decimal(str(raw_config["min_oi_change_pct"])),
        max_price_change_pct=Decimal(str(raw_config["max_price_change_pct"])),
        required_negative_funding_samples=int(
            str(raw_config["required_negative_funding_samples"])
        ),
        max_staleness_seconds=int(str(raw_config["max_staleness_seconds"])),
    )
    conditions = tuple(_resume_condition(item) for item in raw_conditions)
    candidate_key = str(snapshot["candidate_key"])
    candidate = CandidateObservation(
        instrument=features.instrument,
        rule_version=config.version,
        window_start=features.window_start,
        window_end=features.window_end,
        summary=signal.summary,
        idempotency_key=candidate_key,
    )
    rule_result = ShortCrowdingResult(
        rule_version=config.version,
        validation_status=config.validation_status,
        instrument=features.instrument,
        window_start=features.window_start,
        window_end=features.window_end,
        idempotency_key=candidate_key,
        matched=True,
        conditions=conditions,
        candidate=candidate,
    )
    return features, rule_result, config, as_of


def _resume_condition(payload: object) -> RuleCondition:
    """恢复一条规则条件并拒绝非对象快照。"""
    if not isinstance(payload, dict):
        raise ValueError("pending conditions 包含非对象")
    actual = payload["actual"]
    threshold = payload["threshold"]
    if not isinstance(actual, str | int) or isinstance(actual, bool):
        raise ValueError("pending condition actual 类型无效")
    if not isinstance(threshold, str | int) or isinstance(threshold, bool):
        raise ValueError("pending condition threshold 类型无效")
    passed = payload["passed"]
    if not isinstance(passed, bool):
        raise ValueError("pending condition passed 类型无效")
    return RuleCondition(
        name=str(payload["name"]),
        actual=actual,
        threshold=threshold,
        passed=passed,
    )


def _snapshot_datetime(value: object, field_name: str) -> datetime:
    """解析持久化 UTC 时间，防止恢复过程引入本地时区。"""
    parsed = datetime.fromisoformat(str(value))
    if parsed.tzinfo is None or parsed.utcoffset() != UTC.utcoffset(parsed):
        raise ValueError(f"pending {field_name} 必须使用 UTC")
    return parsed


def _base_signal_snapshot(
    features: FeatureResult,
    rule_result: ShortCrowdingResult,
    config: ShortCrowdingConfig,
    as_of: datetime,
) -> dict[str, JsonValue]:
    """持久化 Task 5 的特征、规则配置、条件、候选键和截止时间。"""
    return {
        "as_of": as_of.isoformat(),
        "feature": _feature_snapshot(features),
        "rule_config": _config_snapshot(config),
        "conditions": [_condition_snapshot(item) for item in rule_result.conditions],
        "candidate_key": rule_result.idempotency_key,
        "validation_status": rule_result.validation_status,
    }


def _feature_snapshot(features: FeatureResult) -> dict[str, JsonValue]:
    """把 Decimal 与 UTC 时间转换为稳定 JSON 特征快照。"""
    return cast(dict[str, JsonValue], _json_compatible(asdict(features)))


def _config_snapshot(config: ShortCrowdingConfig) -> dict[str, JsonValue]:
    """把显式规则阈值转换为可审计 JSON。"""
    return cast(dict[str, JsonValue], _json_compatible(asdict(config)))


def _condition_snapshot(condition: RuleCondition) -> dict[str, JsonValue]:
    """把一个不可变规则条件转换为 JSON。"""
    return cast(dict[str, JsonValue], _json_compatible(asdict(condition)))


def _rule_snapshot(
    rule_result: ShortCrowdingResult,
    config: ShortCrowdingConfig,
) -> dict[str, JsonValue]:
    """合并规则配置、全部条件和候选语义。"""
    candidate = rule_result.candidate
    assert candidate is not None
    return {
        "rule_config": _config_snapshot(config),
        "conditions": [_condition_snapshot(item) for item in rule_result.conditions],
        "candidate": cast(dict[str, JsonValue], _json_compatible(asdict(candidate))),
        "matched": rule_result.matched,
        "validation_status": rule_result.validation_status,
    }


def _observation_payload(row: MarketObservationRecord) -> dict[str, JsonValue]:
    """生成同时用于内容哈希和 Semantica metadata 的规范 observation。"""
    return {
        "database_id": str(row.id),
        "source": row.source,
        "instrument": row.instrument,
        "observed_at": row.observed_at.isoformat(),
        "collection_slot_at": row.collection_slot_at.isoformat(),
        "kind": row.kind,
        "numeric_value": str(row.numeric_value) if row.numeric_value is not None else None,
        "unit": row.unit,
        "snapshot": cast(dict[str, JsonValue], row.snapshot),
    }


def _observation_fact(row: MarketObservationRecord) -> str:
    """生成模型只能原样选择的当前 observation 事实。"""
    return (
        f"采集槽 {row.collection_slot_at.isoformat()} 的 {row.kind} 为 "
        f"{row.numeric_value} {row.unit or 'UNITLESS'}。"
    )


def _feature_fact(features: FeatureResult) -> str:
    """生成不含预测含义的窗口特征规范事实。"""
    return (
        f"窗口 {features.window_start.isoformat()} 至 {features.window_end.isoformat()}："
        f"OI 变化 {features.oi_change_pct}%，价格变化 {features.price_change_pct}%，"
        f"末尾连续负资金费率样本 {features.trailing_negative_funding_count}/"
        f"{features.funding_sample_count}。"
    )


def _condition_fact(condition: RuleCondition) -> str:
    """生成只陈述本次实际值、阈值和布尔结果的规则条件事实。"""
    state = "通过" if condition.passed else "未通过"
    return (
        f"规则条件 {condition.name} 本次{state}：实际值 {condition.actual}，"
        f"阈值 {condition.threshold}。"
    )


def _candidate_fact(rule_result: ShortCrowdingResult) -> str:
    """生成明确非预测、非投资建议的候选规则事实。"""
    passed = sum(condition.passed for condition in rule_result.conditions)
    return (
        f"未验证演示规则 {rule_result.rule_version} 的 {passed}/"
        f"{len(rule_result.conditions)} 项当前条件通过，形成候选观察事件。"
    )


def _condition_score(rule_result: ShortCrowdingResult) -> float:
    """把通过条件比例映射到数据库既有 0..1 score 字段。"""
    if not rule_result.conditions:
        return 0.0
    return sum(condition.passed for condition in rule_result.conditions) / len(
        rule_result.conditions
    )


def _content_hash(value: object) -> str:
    """对 JSON 兼容领域内容计算确定性 SHA-256。"""
    canonical = json.dumps(
        _json_compatible(value),
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )
    return sha256(canonical.encode("utf-8")).hexdigest()


def _json_compatible(value: object) -> JsonValue:
    """递归规范 Decimal、UTC 时间、UUID 和枚举，避免哈希依赖 Python repr。"""
    if value is None or isinstance(value, str | int | float | bool):
        return value
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, Enum):
        return str(value.value)
    if isinstance(value, Mapping):
        return {str(key): _json_compatible(item) for key, item in value.items()}
    if isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        return [_json_compatible(item) for item in value]
    raise TypeError(f"不能规范为 JSON 的类型：{type(value).__name__}")


def _ref_payload(ref: EvidenceRef) -> dict[str, JsonValue]:
    """把领域 EvidenceRef 保存到信号快照，供幂等重试读回。"""
    return {
        "entity_id": ref.entity_id,
        "kind": ref.kind.value,
        "occurred_at": ref.occurred_at.isoformat(),
        "content_hash": ref.content_hash,
    }


def _ref_from_payload(payload: Mapping[str, object]) -> EvidenceRef:
    """从受数据库约束保护的信号快照恢复领域 EvidenceRef。"""
    from whysignal.evidence.models import EvidenceKind

    return EvidenceRef(
        entity_id=str(payload["entity_id"]),
        kind=EvidenceKind(str(payload["kind"])),
        occurred_at=datetime.fromisoformat(str(payload["occurred_at"])),
        content_hash=str(payload["content_hash"]),
    )
