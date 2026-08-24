"""按事件时间推进匿名演示回放，并复用线上特征、规则和调查语义。"""

import json
from collections.abc import Sequence
from datetime import datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Literal, cast
from uuid import NAMESPACE_URL, UUID, uuid5

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from whysignal.agent.fake_provider import FakeInvestigationProvider
from whysignal.agent.models import ContextEvidence, InvestigationRequest, InvestigationResult
from whysignal.evidence.models import EvidenceKind, EvidenceRef, JsonValue
from whysignal.evidence.semantica_adapter import SemanticaAdapter
from whysignal.features.engine import FeatureEngine
from whysignal.features.models import FeatureWindow
from whysignal.market.models import MarketSnapshot
from whysignal.persistence.models import EvidenceRefRecord, SignalOutcomeRecord
from whysignal.persistence.repositories import (
    MarketObservationRepository,
    SignalOutcomeRepository,
    SignalRepository,
)
from whysignal.persistence.session import create_session_factory
from whysignal.replay.models import (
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
    "同一次隔离回放中，除首次命中外再次出现相同 "
    "instrument + rule_version + window_start 候选键的次数。"
)


class EvaluationService:
    """只在固定结果窗口到期后计算并持久化事后市场表现。"""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        dataset: ReplayDataset,
    ) -> None:
        self._session_factory = session_factory
        self._dataset = dataset

    async def evaluate(
        self,
        *,
        signal_id: UUID,
        evaluation_as_of: datetime,
    ) -> SignalOutcomeRecord | None:
        """到期前不读取也不写入后续结果，到期后按事件时间计算一次。"""
        due_at = self._dataset.candidate_as_of + timedelta(
            minutes=self._dataset.evaluation_window_minutes
        )
        if evaluation_as_of < due_at:
            return None
        outcome_snapshots = tuple(
            item
            for item in self._dataset.snapshots
            if self._dataset.candidate_as_of <= item.collection_slot_at <= due_at
            and item.observed_at <= evaluation_as_of
        )
        if not outcome_snapshots or outcome_snapshots[-1].collection_slot_at != due_at:
            raise ValueError("EVALUATION_WINDOW_INCOMPLETE: 缺少到期快照")
        first_price = outcome_snapshots[0].price
        realized_return = _percentage_change(outcome_snapshots[-1].price, first_price)
        max_abs_move = max(
            abs(_percentage_change(item.price, first_price)) for item in outcome_snapshots
        )
        direction = "UP" if realized_return > 0 else "DOWN" if realized_return < 0 else "FLAT"
        snapshot: dict[str, JsonValue] = {
            "dataset_id": self._dataset.dataset_id,
            "data_classification": self._dataset.data_classification,
            "evaluation_due_at": due_at.isoformat(),
            "evaluated_at": evaluation_as_of.isoformat(),
            "start_price": str(first_price),
            "end_price": str(outcome_snapshots[-1].price),
            "realized_return_pct": str(realized_return),
            "max_abs_move_pct": str(max_abs_move),
            "snapshot_slots": [item.collection_slot_at.isoformat() for item in outcome_snapshots],
        }
        async with self._session_factory() as session, session.begin():
            signal_repository = SignalRepository(session)
            signal = await signal_repository.lock_for_update(signal_id)
            repository = SignalOutcomeRepository(session)
            outcome = await repository.get_or_create(
                signal_id=signal_id,
                evaluated_at=evaluation_as_of,
                evaluation_window_end=due_at,
                direction=direction,
                realized_return_pct=realized_return,
                max_abs_move_pct=max_abs_move,
                snapshot=snapshot,
            )
            if SignalStatus(signal.status) is not SignalStatus.EVALUATED:
                await signal_repository.transition_status(signal, SignalStatus.EVALUATED)
            return outcome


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


async def run_replay(request: ReplayRequest) -> ReplayReport:
    """按事件时间推进回放，任何组件都只能读取当前 as_of 之前的数据。"""
    dataset = _load_dataset(request.dataset_path)
    if dataset.candidate_as_of != request.candidate_as_of:
        raise ValueError("ReplayRequest candidate_as_of 与夹具不一致")

    engine, session_factory = create_session_factory(request.database_url)
    evidence = SemanticaAdapter(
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
            notification_count = int(result.status is SignalStatus.NOTIFIED)
            suppressed_count = int(result.status is SignalStatus.SUPPRESSED)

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
                record = await EvaluationService(session_factory, dataset).evaluate(
                    signal_id=result.signal_id,
                    evaluation_as_of=request.evaluation_as_of,
                )
                if record is not None:
                    outcomes = (_outcome_report(record),)

        citation_correctness = await _citation_correctness(
            session_factory,
            evidence,
            result.result if result is not None else None,
        )
        calls = tuple(_provider_call_audit(item) for item in provider.calls)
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
            candidate_count=int(rule_result.matched),
            notification_count=notification_count,
            suppressed_count=suppressed_count,
            duplicate_count=0,
            duplicate_definition=_DUPLICATE_DEFINITION,
            citation_correctness_pct=citation_correctness,
            average_latency_seconds=average_latency,
            fake_provider_call_count=len(provider.calls),
            fake_provider_calls=calls,
            evaluated_outcome_count=len(outcomes),
            outcomes=outcomes,
        )
    finally:
        await engine.dispose()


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
    evidence: SemanticaAdapter,
    investigation_result: InvestigationResult | None,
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
    by_id = {record.entity_id: record for record in records}
    valid = 0
    for entity_id in cited_ids:
        record = by_id.get(entity_id)
        if record is None:
            continue
        ref = EvidenceRef(
            entity_id=record.entity_id,
            kind=EvidenceKind(record.evidence_kind),
            occurred_at=record.occurred_at,
            content_hash=record.content_hash,
        )
        integrity = evidence.verify_integrity(ref)
        if integrity.valid and evidence.get_lineage(ref).root_ref == ref:
            valid += 1
    return (
        Decimal(valid) / Decimal(len(cited_ids)) * Decimal("100")
    ).quantize(_PERCENT_QUANTUM, rounding=ROUND_HALF_UP)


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


def _outcome_report(record: SignalOutcomeRecord) -> ReplayOutcome:
    """从持久化快照恢复报告 Decimal，避免二进制浮点再次舍入。"""
    return ReplayOutcome(
        evaluation_due_at=record.evaluation_window_end,
        evaluated_at=record.evaluated_at,
        direction=cast(Literal["UP", "DOWN", "FLAT"], record.direction),
        realized_return_pct=Decimal(str(record.snapshot["realized_return_pct"])),
        max_abs_move_pct=Decimal(str(record.snapshot["max_abs_move_pct"])),
    )
