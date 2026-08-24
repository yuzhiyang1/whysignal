"""按事件时间推进匿名演示回放，并复用线上特征、规则和调查语义。"""

import json
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from enum import Enum
from hashlib import sha256
from pathlib import Path
from typing import Literal, cast
from uuid import NAMESPACE_URL, UUID, uuid5

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from whysignal.agent.fake_provider import FakeInvestigationProvider
from whysignal.agent.models import ContextEvidence, InvestigationRequest, InvestigationResult
from whysignal.evidence.models import (
    EvidenceKind,
    EvidenceObservation,
    EvidenceOutcome,
    EvidenceRef,
    JsonValue,
)
from whysignal.evidence.port import EvidencePort
from whysignal.evidence.post_decision import PostDecisionEvidenceService
from whysignal.evidence.semantica_adapter import SemanticaAdapter
from whysignal.features.engine import FeatureEngine
from whysignal.features.models import FeatureWindow
from whysignal.market.models import MarketSnapshot
from whysignal.persistence.models import (
    EvidenceRefRecord,
    InvestigationAttemptRecord,
    MarketObservationRecord,
    PostDecisionEvidenceOutboxRecord,
    SignalOutcomeRecord,
    SignalRecord,
)
from whysignal.persistence.repositories import (
    MarketObservationRepository,
    PostDecisionEvidenceOutboxRepository,
    SignalOutcomeRepository,
    SignalRepository,
)
from whysignal.persistence.session import create_session_factory
from whysignal.replay.models import (
    CandidateAttemptStatistics,
    FakeProviderCallAudit,
    ReplayDataset,
    ReplayOutcome,
    ReplayReport,
    ReplayRequest,
    ReplaySnapshot,
)
from whysignal.rules.models import ShortCrowdingConfig
from whysignal.rules.short_crowding import ShortCrowdingRule
from whysignal.signals.models import SignalStatus
from whysignal.signals.service import SignalInvestigationService

_PERCENT_QUANTUM = Decimal("0.0001")
_DUPLICATE_DEFINITION = (
    "同一次隔离回放中，除首次命中外再次出现相同 ShortCrowdingResult.idempotency_key "
    "候选键的次数；该键由 instrument + rule_version + window_start 生成。"
)


class EvaluationService:
    """仅从已持久化信号与 PG observation 幂等计算实时事后表现。"""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        evidence_port: EvidencePort,
        post_decision_service: PostDecisionEvidenceService | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._post_decision = post_decision_service or PostDecisionEvidenceService(
            session_factory,
            evidence_port,
        )

    async def evaluate(
        self,
        *,
        signal_id: UUID,
        evaluation_as_of: datetime,
    ) -> SignalOutcomeRecord | None:
        """按信号自身窗口评估；PG 事实先提交，Semantica 由 outbox 恢复。"""
        _require_utc(evaluation_as_of, "evaluation_as_of")
        async with self._session_factory() as session:
            signal = await session.get(SignalRecord, signal_id)
            if signal is None:
                raise KeyError(f"信号不存在：{signal_id}")
            due_at = signal.evaluation_due_at
            if evaluation_as_of < due_at:
                return None
            existing = await SignalOutcomeRepository(session).find(signal_id)
            if existing is not None:
                aggregate_id = existing.id
                outcome = existing
                # 已有 PG 事实不能被新的 wall clock 或参数改写，只恢复同一 outbox。
                await self._post_decision.process_aggregate("OUTCOME", aggregate_id)
                return outcome
            if SignalStatus(signal.status) not in {
                SignalStatus.NOTIFIED,
                SignalStatus.SUPPRESSED,
                SignalStatus.INCONCLUSIVE,
            }:
                return None
            rows = await MarketObservationRepository(session).list_window(
                instrument=signal.instrument,
                window_start=signal.window_end,
                window_end=due_at,
                as_of=evaluation_as_of,
            )
            candidate_record = await session.scalar(
                select(EvidenceRefRecord).where(
                    EvidenceRefRecord.signal_id == signal_id,
                    EvidenceRefRecord.evidence_kind == EvidenceKind.SIGNAL_CANDIDATE.value,
                )
            )
            attempt = await session.scalar(
                select(InvestigationAttemptRecord).where(
                    InvestigationAttemptRecord.signal_id == signal_id
                )
            )
        if candidate_record is None:
            raise RuntimeError("Outcome 缺少 SignalCandidate EvidenceRef")
        if attempt is None:
            raise RuntimeError("Outcome 缺少 investigation attempt")
        _validate_candidate_binding(signal, candidate_record, attempt)
        price_rows = tuple(row for row in rows if row.kind == "PRICE")
        _validate_evaluation_price_window(
            price_rows,
            signal.window_end,
            due_at,
            5,
        )
        first_price = _required_numeric_value(price_rows[0])
        realized_return = _percentage_change(
            _required_numeric_value(price_rows[-1]),
            first_price,
        )
        max_abs_move = max(
            abs(_percentage_change(_required_numeric_value(item), first_price))
            for item in price_rows
        )
        direction = "UP" if realized_return > 0 else "DOWN" if realized_return < 0 else "FLAT"
        candidate_ref = _evidence_ref_from_record(candidate_record)
        observations = tuple(_evidence_observation(row) for row in price_rows)
        outcome_id = uuid5(
            NAMESPACE_URL,
            f"{signal_id}|outcome.v1|{due_at.isoformat()}",
        )
        snapshot: dict[str, JsonValue] = {
            "evaluation_due_at": due_at.isoformat(),
            "evaluated_at": evaluation_as_of.isoformat(),
            "instrument": signal.instrument,
            "rule_version": signal.rule_version,
            "signal_window_start": signal.window_start.isoformat(),
            "signal_window_end": signal.window_end.isoformat(),
            "start_price": str(first_price),
            "end_price": str(_required_numeric_value(price_rows[-1])),
            "realized_return_pct": str(realized_return),
            "max_abs_move_pct": str(max_abs_move),
            "snapshot_slots": [item.collection_slot_at.isoformat() for item in price_rows],
            "candidate_evidence_ref": _ref_payload(candidate_ref),
        }
        classifications = {
            str(row.snapshot.get("data_classification"))
            for row in price_rows
            if row.snapshot.get("data_classification") is not None
        }
        if classifications:
            snapshot["data_classification"] = sorted(classifications)[0]
        evidence_outcome = EvidenceOutcome(
            external_id=f"signal-outcome:{signal.idempotency_key}:outcome.v1",
            outcome_id=str(outcome_id),
            signal_id=str(signal_id),
            evaluated_at=evaluation_as_of,
            evaluation_due_at=due_at,
            direction=cast(Literal["UP", "DOWN", "FLAT"], direction),
            realized_return_pct=realized_return,
            max_abs_move_pct=max_abs_move,
            evaluation_version="outcome.v1",
            content_hash=_content_hash(
                {
                    **snapshot,
                    "outcome_id": str(outcome_id),
                    "signal_id": str(signal_id),
                    "direction": direction,
                    "evaluation_version": "outcome.v1",
                }
            ),
            metadata={
                "candidate_key": signal.idempotency_key,
                "rule_version": signal.rule_version,
                "window_start": signal.window_start.isoformat(),
                "window_end": signal.window_end.isoformat(),
            },
        )
        outbox_payload = _outcome_outbox_payload(
            evidence_outcome,
            candidate_ref,
            observations,
        )
        async with self._session_factory() as session, session.begin():
            locked_signal = await SignalRepository(session).lock_for_update(signal_id)
            if (
                locked_signal.instrument != signal.instrument
                or locked_signal.rule_version != signal.rule_version
                or locked_signal.window_start != signal.window_start
                or locked_signal.window_end != signal.window_end
                or locked_signal.evaluation_due_at != due_at
            ):
                raise RuntimeError("EVALUATION_SIGNAL_BINDING_CHANGED")
            repository = SignalOutcomeRepository(session)
            outcome_record = await repository.get_or_create(
                outcome_id=outcome_id,
                signal_id=signal_id,
                evaluated_at=evaluation_as_of,
                evaluation_window_end=due_at,
                direction=direction,
                realized_return_pct=realized_return,
                max_abs_move_pct=max_abs_move,
                snapshot=snapshot,
            )
            await PostDecisionEvidenceOutboxRepository(session).get_or_create(
                signal_id=signal_id,
                aggregate_kind="OUTCOME",
                aggregate_id=outcome_id,
                payload=outbox_payload,
            )
        await self._post_decision.process_aggregate("OUTCOME", outcome_id)
        return outcome_record

    async def recover_due(
        self,
        *,
        evaluation_as_of: datetime,
        limit: int = 100,
    ) -> tuple[SignalOutcomeRecord, ...]:
        """每轮从 PG 恢复全部已到期终态信号，不依赖 ReplayDataset 内存。"""
        _require_utc(evaluation_as_of, "evaluation_as_of")
        if not 1 <= limit <= 1000:
            raise ValueError("评估恢复 limit 必须位于 1 到 1000")
        async with self._session_factory() as session:
            signal_ids = tuple(
                await session.scalars(
                    select(SignalRecord.id)
                    .where(
                        SignalRecord.evaluation_due_at <= evaluation_as_of,
                        SignalRecord.status.in_(
                            (
                                SignalStatus.NOTIFIED,
                                SignalStatus.SUPPRESSED,
                                SignalStatus.INCONCLUSIVE,
                            )
                        ),
                    )
                    .order_by(SignalRecord.evaluation_due_at, SignalRecord.id)
                    .limit(limit)
                )
            )
        records: list[SignalOutcomeRecord] = []
        for signal_id in signal_ids:
            record = await self.evaluate(
                signal_id=signal_id,
                evaluation_as_of=evaluation_as_of,
            )
            if record is not None:
                records.append(record)
        return tuple(records)


class _ReplayContextSource:
    """只把事件时间不晚于调查边界的合成上下文交给现有调查服务。"""

    def __init__(self, dataset: ReplayDataset) -> None:
        self._dataset = dataset

    async def load_context(
        self,
        *,
        candidate_key: str,
        instrument: str,
        as_of: datetime,
    ) -> Sequence[ContextEvidence]:
        """按 as_of 过滤，候选键和标的由上层既有校验负责。"""
        del candidate_key, instrument
        return tuple(
            ContextEvidence(
                external_id=item.external_id,
                occurred_at=item.occurred_at,
                source="SYNTHETIC_DEMO_FIXTURE",
                fact=item.fact,
                role=item.role,
                metadata={"data_classification": self._dataset.data_classification},
            )
            for item in self._dataset.contexts
            if item.occurred_at <= as_of
        )


async def run_replay(
    request: ReplayRequest,
    *,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
    evidence_port: EvidencePort | None = None,
) -> ReplayReport:
    """按事件时间推进回放，任何组件都只能读取当前 as_of 之前的数据。"""
    dataset = _load_dataset(request.dataset_path)
    if dataset.candidate_as_of != request.candidate_as_of:
        raise ValueError("ReplayRequest candidate_as_of 与夹具不一致")

    owned_engine = None
    if session_factory is None:
        owned_engine, session_factory = create_session_factory(request.database_url)
    evidence = evidence_port or SemanticaAdapter(
        request.semantica_provenance_path,
        request.semantica_state_path,
    )
    provider = FakeInvestigationProvider()
    try:
        visible = tuple(
            item
            for item in dataset.snapshots
            if item.collection_slot_at <= request.candidate_as_of
            and item.observed_at <= request.candidate_as_of
        )
        await _persist_snapshots(session_factory, dataset, visible)
        rule_config = _rule_config(dataset)
        features = FeatureEngine().calculate(
            FeatureWindow(
                window_start=request.candidate_as_of
                - timedelta(minutes=rule_config.window_minutes),
                window_end=request.candidate_as_of,
                snapshots=tuple(_market_snapshot(item, dataset.instrument) for item in visible),
                instrument=dataset.instrument,
            ),
            request.candidate_as_of,
        )
        rule_result = ShortCrowdingRule(rule_config).evaluate(
            features,
            request.candidate_as_of,
        )
        candidate_attempts = (
            (rule_result.idempotency_key,) if rule_result.matched else ()
        )
        candidate_stats = summarize_candidate_attempts(candidate_attempts)

        notification_count = 0
        suppressed_count = 0
        result = None
        if rule_result.matched:
            investigation = SignalInvestigationService(
                session_factory,
                evidence,
                provider,
                context_source=_ReplayContextSource(dataset),
            )
            result = await investigation.investigate(
                features=features,
                rule_result=rule_result,
                rule_config=rule_config,
                as_of=request.candidate_as_of,
            )
            notification_count = int(
                result.result is not None and result.result.decision == "NOTIFY"
            )
            suppressed_count = int(
                result.result is not None and result.result.decision == "SUPPRESS"
            )

        outcomes: tuple[ReplayOutcome, ...] = ()
        if result is not None:
            due_at = dataset.candidate_as_of + timedelta(
                minutes=dataset.evaluation_window_minutes
            )
            if request.evaluation_as_of >= due_at:
                outcome_visible = tuple(
                    item
                    for item in dataset.snapshots
                    if item.collection_slot_at <= request.evaluation_as_of
                    and item.observed_at <= request.evaluation_as_of
                )
                await _persist_snapshots(session_factory, dataset, outcome_visible)
                post_decision = PostDecisionEvidenceService(session_factory, evidence)
                record = await EvaluationService(
                    session_factory,
                    evidence,
                    post_decision,
                ).evaluate(
                    signal_id=result.signal_id,
                    evaluation_as_of=request.evaluation_as_of,
                )
                if record is not None:
                    outbox = await _outbox_for_outcome(session_factory, record.id)
                    outcomes = (_outcome_report(record, _required_outbox_ref(outbox)),)

        citation_correctness = await _citation_correctness(
            session_factory,
            evidence,
            result.result if result is not None else None,
            as_of=request.candidate_as_of,
        )
        call_requests = tuple(provider.calls)
        if not call_requests and result is not None:
            call_requests = await _persisted_provider_requests(
                session_factory,
                result.signal_id,
            )
        calls = tuple(_provider_call_audit(item) for item in call_requests)
        average_latency = (
            Decimal(str((request.candidate_as_of - features.latest_observed_at).total_seconds()))
            .quantize(_PERCENT_QUANTUM, rounding=ROUND_HALF_UP)
            if rule_result.matched
            else Decimal("0.0000")
        )
        return ReplayReport(
            dataset_id=dataset.dataset_id,
            data_classification=dataset.data_classification,
            disclaimer=dataset.disclaimer,
            rule_version="short_crowding.v1",
            candidate_attempt_count=candidate_stats.attempt_count,
            unique_accepted_candidate_count=candidate_stats.unique_accepted_count,
            candidate_count=candidate_stats.unique_accepted_count,
            notification_count=notification_count,
            notification_count_definition="NOTIFIED_DECISION_COUNT",
            suppressed_count=suppressed_count,
            duplicate_count=candidate_stats.duplicate_count,
            duplicate_definition=_DUPLICATE_DEFINITION,
            citation_correctness_pct=citation_correctness,
            average_latency_seconds=average_latency,
            fake_provider_call_count=len(calls),
            fake_provider_calls=calls,
            evaluated_outcome_count=len(outcomes),
            outcomes=outcomes,
        )
    finally:
        if owned_engine is not None:
            await owned_engine.dispose()


def _load_dataset(path: Path) -> ReplayDataset:
    """从 UTF-8 JSON 加载严格夹具，Decimal 保留文本精度。"""
    payload = json.loads(path.read_text(encoding="utf-8"), parse_float=Decimal)
    return ReplayDataset.model_validate(payload)


def _rule_config(dataset: ReplayDataset) -> ShortCrowdingConfig:
    """把夹具阈值映射到现有规则领域对象。"""
    config = dataset.rule_config
    return ShortCrowdingConfig(
        version=config.version,
        validation_status=config.validation_status,
        window_minutes=config.window_minutes,
        min_oi_change_pct=config.min_oi_change_pct,
        max_price_change_pct=config.max_price_change_pct,
        required_negative_funding_samples=config.required_negative_funding_samples,
        max_staleness_seconds=config.max_staleness_seconds,
    )


def _market_snapshot(snapshot: ReplaySnapshot, instrument: str) -> MarketSnapshot:
    """把合成夹具映射到既有完整快照领域模型。"""
    return MarketSnapshot(
        instrument=instrument,
        price=snapshot.price,
        volume_24h=snapshot.volume_24h,
        open_interest=snapshot.open_interest,
        funding_rate=snapshot.funding_rate,
        price_observed_at=snapshot.observed_at,
        volume_observed_at=snapshot.observed_at,
        open_interest_observed_at=snapshot.observed_at,
        funding_observed_at=snapshot.observed_at,
        collection_slot_at=snapshot.collection_slot_at,
    )


async def _persist_snapshots(
    session_factory: async_sessionmaker[AsyncSession],
    dataset: ReplayDataset,
    snapshots: Sequence[ReplaySnapshot],
) -> None:
    """将当前事件时间已可见的演示事实写入现有行情仓储。"""
    async with session_factory() as session, session.begin():
        repository = MarketObservationRepository(session)
        for snapshot in snapshots:
            for kind, value, unit in (
                ("PRICE", snapshot.price, "USDT"),
                ("VOLUME_24H", snapshot.volume_24h, "BTC"),
                ("OPEN_INTEREST", snapshot.open_interest, "CONTRACTS"),
                ("FUNDING_RATE", snapshot.funding_rate, "RATIO"),
            ):
                await repository.get_or_create(
                    source="SYNTHETIC_DEMO_FIXTURE",
                    instrument=dataset.instrument,
                    observed_at=snapshot.observed_at,
                    collection_slot_at=snapshot.collection_slot_at,
                    snapshot={
                        "dataset_id": dataset.dataset_id,
                        "data_classification": dataset.data_classification,
                    },
                    kind=kind,
                    numeric_value=value,
                    unit=unit,
                    record_id=uuid5(
                        NAMESPACE_URL,
                        "|".join(
                            (
                                dataset.dataset_id,
                                snapshot.collection_slot_at.isoformat(),
                                kind,
                            )
                        ),
                    ),
                )


async def _citation_correctness(
    session_factory: async_sessionmaker[AsyncSession],
    evidence: EvidencePort,
    investigation_result: InvestigationResult | None,
    *,
    as_of: datetime,
) -> Decimal:
    """以 PostgreSQL 保存的引用定位真实 Semantica 实体并校验完整性。"""
    if investigation_result is None:
        return Decimal("0.0000")
    claims = (
        *investigation_result.confirmed_facts,
        *investigation_result.supporting_evidence,
        *investigation_result.counter_evidence,
    )
    cited_ids = tuple(
        dict.fromkeys(ref for claim in claims for ref in claim.evidence_refs)
    )
    if not cited_ids:
        return Decimal("0.0000")
    async with session_factory() as session:
        records = tuple(
            await session.scalars(
                select(EvidenceRefRecord).where(EvidenceRefRecord.entity_id.in_(cited_ids))
            )
        )
    persisted_refs = {
        record.entity_id: EvidenceRef(
            entity_id=record.entity_id,
            kind=EvidenceKind(record.evidence_kind),
            occurred_at=record.occurred_at,
            content_hash=record.content_hash,
        )
        for record in records
    }
    return calculate_citation_correctness(
        cited_ids,
        persisted_refs,
        evidence,
        as_of=as_of,
    )


def calculate_citation_correctness(
    cited_ids: Sequence[str],
    persisted_refs: Mapping[str, EvidenceRef],
    evidence: EvidencePort,
    *,
    as_of: datetime,
) -> Decimal:
    """按实体存在性、事件边界、完整性和可解析 lineage 计算精确比例。"""
    unique_ids = tuple(dict.fromkeys(cited_ids))
    if not unique_ids:
        return Decimal("0.0000")
    valid = 0
    for entity_id in unique_ids:
        ref = persisted_refs.get(entity_id)
        if ref is None or ref.occurred_at > as_of:
            continue
        try:
            integrity = evidence.verify_integrity(ref)
            lineage = evidence.get_lineage(ref)
        except (KeyError, RuntimeError, ValueError):
            continue
        if integrity.valid and lineage.root_ref == ref:
            valid += 1
    return (
        Decimal(valid) / Decimal(len(unique_ids)) * Decimal("100")
    ).quantize(_PERCENT_QUANTUM, rounding=ROUND_HALF_UP)


def summarize_candidate_attempts(
    idempotency_keys: Sequence[str],
) -> CandidateAttemptStatistics:
    """从实际规则命中事件的既有幂等键计算唯一候选和重复尝试。"""
    unique_count = len(set(idempotency_keys))
    return CandidateAttemptStatistics(
        attempt_count=len(idempotency_keys),
        unique_accepted_count=unique_count,
        duplicate_count=len(idempotency_keys) - unique_count,
    )


def _provider_call_audit(request: InvestigationRequest) -> FakeProviderCallAudit:
    """把真实模型请求转换为不依赖数据库随机主键的边界审计。"""
    market_items = tuple(
        item
        for item in request.evidence_package
        if item.evidence_kind == "Observation" and item.fact.startswith("采集槽 ")
    )
    market_slots = {item.occurred_at for item in market_items}
    return FakeProviderCallAudit(
        candidate_key=request.candidate_key,
        as_of=request.as_of,
        evidence_refs=tuple(item.evidence_ref for item in request.evidence_package),
        market_snapshot_count=len(market_slots),
        latest_evidence_at=max(item.occurred_at for item in request.evidence_package),
        future_evidence_count=sum(
            item.occurred_at > request.as_of for item in request.evidence_package
        ),
    )


def _percentage_change(latest: Decimal, first: Decimal) -> Decimal:
    """在 Decimal 域内计算并量化结果，Float 仅由仓储边界负责转换。"""
    if first == 0:
        raise ValueError("EVALUATION_ZERO_DENOMINATOR: price")
    return ((latest - first) / first * Decimal("100")).quantize(
        _PERCENT_QUANTUM,
        rounding=ROUND_HALF_UP,
    )


def _outcome_report(record: SignalOutcomeRecord, evidence_ref: EvidenceRef) -> ReplayOutcome:
    """从持久化快照恢复报告 Decimal，避免二进制浮点再次舍入。"""
    return ReplayOutcome(
        evaluation_due_at=record.evaluation_window_end,
        evaluated_at=record.evaluated_at,
        evidence_ref=evidence_ref.entity_id,
        direction=cast(Literal["UP", "DOWN", "FLAT"], record.direction),
        realized_return_pct=Decimal(str(record.snapshot["realized_return_pct"])),
        max_abs_move_pct=Decimal(str(record.snapshot["max_abs_move_pct"])),
    )


async def _outbox_for_outcome(
    session_factory: async_sessionmaker[AsyncSession],
    outcome_id: UUID,
) -> PostDecisionEvidenceOutboxRecord:
    """读取 Outcome 对应的唯一 outbox，供确定性报告恢复 EvidenceRef。"""
    async with session_factory() as session:
        row = await PostDecisionEvidenceOutboxRepository(
            session
        ).find_by_aggregate("OUTCOME", outcome_id)
    if row is None:
        raise RuntimeError("Outcome 缺少事后证据 outbox")
    return row


def _required_outbox_ref(row: PostDecisionEvidenceOutboxRecord) -> EvidenceRef:
    """回放完成报告只接受已真正落入 Semantica 的 Outcome 引用。"""
    if row.status != "RECORDED" or not isinstance(row.evidence_ref, dict):
        raise RuntimeError("Outcome 证据仍处于 PENDING")
    return EvidenceRef(
        entity_id=str(row.evidence_ref["entity_id"]),
        kind=EvidenceKind(str(row.evidence_ref["kind"])),
        occurred_at=datetime.fromisoformat(str(row.evidence_ref["occurred_at"])),
        content_hash=str(row.evidence_ref["content_hash"]),
    )


async def _persisted_provider_requests(
    session_factory: async_sessionmaker[AsyncSession],
    signal_id: UUID,
) -> tuple[InvestigationRequest, ...]:
    """终态幂等重放从不可变 attempt 快照恢复首次真实模型调用审计。"""
    async with session_factory() as session:
        attempt = await session.scalar(
            select(InvestigationAttemptRecord).where(
                InvestigationAttemptRecord.signal_id == signal_id
            )
        )
    if attempt is None or attempt.model_request_snapshot is None:
        return ()
    return (InvestigationRequest.model_validate(attempt.model_request_snapshot),)


def _validate_evaluation_price_window(
    rows: Sequence[MarketObservationRecord],
    window_start: datetime,
    window_end: datetime,
    interval_minutes: int,
) -> None:
    """要求 Outcome 价格观察完整覆盖闭区间，禁止用缺口窗口计算结果。"""
    interval = timedelta(minutes=interval_minutes)
    expected_count = int((window_end - window_start) / interval) + 1
    slots = tuple(row.collection_slot_at for row in rows)
    expected_slots = tuple(window_start + index * interval for index in range(expected_count))
    if slots != expected_slots:
        raise ValueError("EVALUATION_WINDOW_INCOMPLETE: PRICE 槽位不完整")


def _required_numeric_value(row: MarketObservationRecord) -> Decimal:
    """Outcome 只接受数据库中的非空 Decimal 价格。"""
    if row.numeric_value is None or not row.numeric_value.is_finite():
        raise ValueError("EVALUATION_PRICE_INVALID: PRICE 必须是有限 Decimal")
    return row.numeric_value


def _evidence_ref_from_record(record: EvidenceRefRecord) -> EvidenceRef:
    """从 PostgreSQL 稳定引用表恢复领域 EvidenceRef。"""
    return EvidenceRef(
        entity_id=record.entity_id,
        kind=EvidenceKind(record.evidence_kind),
        occurred_at=record.occurred_at,
        content_hash=record.content_hash,
    )


def _validate_candidate_binding(
    signal: SignalRecord,
    candidate_record: EvidenceRefRecord,
    attempt: InvestigationAttemptRecord,
) -> None:
    """锁定 Outcome 的 signal/instrument/rule/window 与调查 Candidate 完全一致。"""
    entries = attempt.evidence_plan.get("entries")
    if not isinstance(entries, list):
        raise RuntimeError("EVALUATION_CANDIDATE_BINDING_INVALID")
    candidates = [
        item
        for item in entries
        if isinstance(item, dict) and item.get("kind") == "SignalCandidate"
    ]
    if len(candidates) != 1:
        raise RuntimeError("EVALUATION_CANDIDATE_BINDING_INVALID")
    entry = candidates[0]
    ref = entry.get("ref")
    domain = entry.get("domain")
    metadata = domain.get("metadata") if isinstance(domain, dict) else None
    candidate = metadata.get("candidate") if isinstance(metadata, dict) else None
    expected = {
        "instrument": signal.instrument,
        "rule_version": signal.rule_version,
        "window_start": signal.window_start.isoformat(),
        "window_end": signal.window_end.isoformat(),
        "idempotency_key": signal.idempotency_key,
    }
    actual_ref = {
        "entity_id": candidate_record.entity_id,
        "kind": candidate_record.evidence_kind,
        "occurred_at": candidate_record.occurred_at.isoformat(),
        "content_hash": candidate_record.content_hash,
    }
    if not isinstance(candidate, dict) or any(
        candidate.get(name) != value for name, value in expected.items()
    ):
        raise RuntimeError("EVALUATION_CANDIDATE_BINDING_INVALID")
    if not isinstance(ref, dict) or any(
        str(ref.get(name)) != value for name, value in actual_ref.items()
    ):
        raise RuntimeError("EVALUATION_CANDIDATE_BINDING_INVALID")


def _evidence_observation(row: MarketObservationRecord) -> EvidenceObservation:
    """按调查链既有规范编码实际参与 Outcome 计算的价格观察。"""
    payload = _observation_payload(row)
    return EvidenceObservation(
        external_id=f"postgresql:market-observation:{row.id}",
        observed_at=row.observed_at,
        source="postgresql:market_observations",
        content_hash=_content_hash(payload),
        metadata=payload,
    )


def _outcome_outbox_payload(
    outcome: EvidenceOutcome,
    candidate_ref: EvidenceRef,
    observations: Sequence[EvidenceObservation],
) -> dict[str, JsonValue]:
    """把 Outcome 与全部实际计算输入固化成可重启重放的不可变 JSONB。"""
    return {
        "version": 1,
        "aggregate_kind": "OUTCOME",
        "candidate_ref": _ref_payload(candidate_ref),
        "observations": [
            {
                "external_id": item.external_id,
                "observed_at": item.observed_at.isoformat(),
                "source": item.source,
                "content_hash": item.content_hash,
                "metadata": dict(item.metadata),
            }
            for item in observations
        ],
        "outcome": {
            "external_id": outcome.external_id,
            "outcome_id": outcome.outcome_id,
            "signal_id": outcome.signal_id,
            "evaluated_at": outcome.evaluated_at.isoformat(),
            "evaluation_due_at": outcome.evaluation_due_at.isoformat(),
            "direction": outcome.direction,
            "realized_return_pct": str(outcome.realized_return_pct),
            "max_abs_move_pct": str(outcome.max_abs_move_pct),
            "evaluation_version": outcome.evaluation_version,
            "content_hash": outcome.content_hash,
            "metadata": dict(outcome.metadata),
        },
    }


def _observation_payload(row: MarketObservationRecord) -> dict[str, JsonValue]:
    """复用调查链的规范字段，使同一 PG observation 得到同一 EvidenceRef。"""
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


def _content_hash(value: object) -> str:
    """按已有证据规则生成确定性 JSON SHA-256。"""
    canonical = json.dumps(
        _json_compatible(value),
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )
    return sha256(canonical.encode("utf-8")).hexdigest()


def _json_compatible(value: object) -> JsonValue:
    """把 Outcome 哈希输入规范为无二进制浮点漂移的 JSON 值。"""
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


def _require_utc(value: datetime, field_name: str) -> None:
    """实时评估边界必须使用 UTC，避免本地时区改变 due 语义。"""
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field_name} 必须包含 UTC 时区")
    if value.utcoffset() != timedelta(0):
        raise ValueError(f"{field_name} 必须使用 UTC")


def _ref_payload(ref: EvidenceRef) -> dict[str, JsonValue]:
    """将稳定 EvidenceRef 双向写入 PostgreSQL Outcome 快照。"""
    return {
        "entity_id": ref.entity_id,
        "kind": ref.kind.value,
        "occurred_at": ref.occurred_at.isoformat(),
        "content_hash": ref.content_hash,
    }
