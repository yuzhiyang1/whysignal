import asyncio
import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import cast

import pytest
import pytest_asyncio
from sqlalchemy import func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from whysignal.agent.fake_provider import FakeInvestigationProvider
from whysignal.agent.models import (
    CitedClaim,
    ContextEvidence,
    InvestigationRequest,
    InvestigationResult,
)
from whysignal.evidence.models import (
    EvidenceDecision,
    EvidenceFeature,
    EvidenceLineage,
    EvidenceObservation,
    EvidenceRef,
    EvidenceRelationType,
    EvidenceRuleCondition,
    EvidenceSignalCandidate,
    ExportFormat,
    IntegrityResult,
)
from whysignal.evidence.semantica_adapter import SemanticaAdapter
from whysignal.features.engine import FeatureEngine
from whysignal.features.models import FeatureWindow
from whysignal.market.models import MarketSnapshot
from whysignal.persistence.models import (
    DerivedFeatureRecord,
    EvidenceRefRecord,
    InvestigationAttemptRecord,
    SignalRecord,
)
from whysignal.persistence.repositories import MarketObservationRepository
from whysignal.rules.models import ShortCrowdingConfig
from whysignal.rules.short_crowding import ShortCrowdingRule
from whysignal.signals.models import SignalStatus
from whysignal.signals.service import SignalInvestigationService


@pytest_asyncio.fixture
async def session_factory() -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    """只连接 whysignal_test 隔离库，并在每条用例后清空业务数据。"""
    database_url = os.getenv("WHYSIGNAL_TEST_DATABASE_URL")
    if database_url is None:
        pytest.skip("需要 WHYSIGNAL_TEST_DATABASE_URL 才能运行 PostgreSQL 集成测试")
    if not (make_url(database_url).database or "").startswith("whysignal_test"):
        pytest.fail("集成测试只允许连接 whysignal_test 前缀的专用数据库")

    engine = create_async_engine(database_url)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        yield factory
    finally:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "TRUNCATE TABLE notification_attempts, evidence_refs, user_feedback, "
                    "signal_outcomes, signals, derived_features, market_observations "
                    "RESTART IDENTITY CASCADE"
                )
            )
        await engine.dispose()


@pytest.mark.asyncio
async def test_collection_slot_round_trips_without_collapsing_reused_funding_timestamp(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """相同 funding 端点时间在两个采集槽中仍应保存并按槽重建。"""
    first_slot = datetime(2026, 8, 24, 0, 0, tzinfo=UTC)
    second_slot = first_slot + timedelta(minutes=5)
    endpoint_timestamp = first_slot - timedelta(minutes=1)
    async with session_factory() as session:
        repository = MarketObservationRepository(session)
        first = await repository.get_or_create(
            source="OKX",
            instrument="BTC-USDT-SWAP",
            observed_at=endpoint_timestamp,
            collection_slot_at=first_slot,
            kind="FUNDING_RATE",
            numeric_value=Decimal("-0.0001"),
            unit="RATE",
        )
        second = await repository.get_or_create(
            source="OKX",
            instrument="BTC-USDT-SWAP",
            observed_at=endpoint_timestamp,
            collection_slot_at=second_slot,
            kind="FUNDING_RATE",
            numeric_value=Decimal("-0.0001"),
            unit="RATE",
        )
        await session.commit()

    async with session_factory() as session:
        rows = await MarketObservationRepository(session).list_window(
            instrument="BTC-USDT-SWAP",
            window_start=first_slot,
            window_end=second_slot,
            as_of=second_slot,
        )

    assert first.id != second.id
    assert [row.collection_slot_at for row in rows] == [first_slot, second_slot]


@pytest.mark.asyncio
async def test_matching_candidate_is_investigated_with_real_pg_and_semantica(
    session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """规则候选应持久化完整依据，写入 AgentDecision 后才进入 NOTIFIED。"""
    snapshots, features, config, rule_result, as_of = _matched_rule_inputs()
    await _persist_snapshots(session_factory, snapshots)
    evidence = SemanticaAdapter(tmp_path / "provenance.db", tmp_path / "agent_state")
    service = SignalInvestigationService(
        session_factory,
        evidence,
        FakeInvestigationProvider(),
    )

    outcome = await service.investigate(
        features=features,
        rule_result=rule_result,
        rule_config=config,
        as_of=as_of,
    )

    async with session_factory() as session:
        signal = await session.get(SignalRecord, outcome.signal_id)
        feature_count = await session.scalar(select(func.count()).select_from(DerivedFeatureRecord))
        ref_count = await session.scalar(
            select(func.count())
            .select_from(EvidenceRefRecord)
            .where(EvidenceRefRecord.signal_id == outcome.signal_id)
        )

    assert signal is not None
    assert signal.status == SignalStatus.NOTIFIED
    assert signal.idempotency_key == rule_result.idempotency_key
    assert signal.snapshot["rule_config"]["validation_status"] == "UNVALIDATED_DEMO_DEFAULT"
    assert len(signal.snapshot["conditions"]) == 4
    assert outcome.result is not None and outcome.result.decision == "NOTIFY"
    assert outcome.decision_ref is not None
    assert feature_count == 1
    assert ref_count == 15  # 8 observations + feature + 4 conditions + candidate + decision
    assert evidence.verify_integrity(outcome.decision_ref).valid is True
    assert len(
        evidence.get_lineage(outcome.decision_ref).related_ids(EvidenceRelationType.USED)
    ) == 14


@pytest.mark.asyncio
async def test_model_timeout_becomes_persisted_inconclusive_decision(
    session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """模型超时仍应写入可追溯的失败关闭决策，绝不能进入 NOTIFIED。"""
    snapshots, features, config, rule_result, as_of = _matched_rule_inputs()
    await _persist_snapshots(session_factory, snapshots)
    evidence = SemanticaAdapter(tmp_path / "provenance.db", tmp_path / "agent_state")
    service = SignalInvestigationService(
        session_factory,
        evidence,
        SlowInvestigationProvider(),
        model_timeout_seconds=0.001,
    )

    outcome = await service.investigate(
        features=features,
        rule_result=rule_result,
        rule_config=config,
        as_of=as_of,
    )

    assert outcome.status == SignalStatus.INCONCLUSIVE
    assert outcome.result is not None and outcome.result.counter_evidence == []
    assert "MODEL_TIMEOUT" in outcome.result.explanation
    assert outcome.decision_ref is not None
    assert evidence.verify_integrity(outcome.decision_ref).valid is True


@pytest.mark.parametrize(
    "provider_kind",
    [
        pytest.param("missing-counter", id="missing-counter-field"),
        pytest.param("bad-reference", id="reference-outside-package"),
        pytest.param("trading-advice", id="forbidden-trading-expression"),
    ],
)
@pytest.mark.asyncio
async def test_invalid_model_outputs_fail_closed_before_terminal_status(
    session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    provider_kind: str,
) -> None:
    """坏 Schema、坏引用与禁语都必须转成有依据的 INCONCLUSIVE。"""
    snapshots, features, config, rule_result, as_of = _matched_rule_inputs()
    await _persist_snapshots(session_factory, snapshots)
    evidence = SemanticaAdapter(tmp_path / "provenance.db", tmp_path / "agent_state")
    providers = {
        "missing-counter": MissingCounterProvider(),
        "bad-reference": BadReferenceProvider(),
        "trading-advice": TradingAdviceProvider(),
    }
    service = SignalInvestigationService(
        session_factory,
        evidence,
        providers[provider_kind],
    )

    outcome = await service.investigate(
        features=features,
        rule_result=rule_result,
        rule_config=config,
        as_of=as_of,
    )

    assert outcome.status == SignalStatus.INCONCLUSIVE
    assert outcome.result is not None and outcome.result.decision == "INCONCLUSIVE"
    assert outcome.result.counter_evidence == []
    assert "INVALID_MODEL_OUTPUT" in outcome.result.explanation
    assert outcome.decision_ref is not None
    assert evidence.verify_integrity(outcome.decision_ref).valid is True


@pytest.mark.parametrize(
    "failure_boundary", ["record_decision", "internal_flush", "flush"]
)
@pytest.mark.asyncio
async def test_semantica_decision_failure_stays_pending_and_resumes_without_model_retry(
    session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    failure_boundary: str,
) -> None:
    """AgentDecision/flush 暂态失败保持 pending，恢复时不重复调用模型。"""
    snapshots, features, config, rule_result, as_of = _matched_rule_inputs()
    await _persist_snapshots(session_factory, snapshots)
    real_adapter = SemanticaAdapter(
        tmp_path / "provenance.db",
        tmp_path / "agent_state",
    )
    evidence = FailingEvidencePort(real_adapter, failure_boundary)
    model = CountingFakeProvider()
    service = SignalInvestigationService(
        session_factory,
        evidence,
        model,
    )

    outcome = await service.investigate(
        features=features,
        rule_result=rule_result,
        rule_config=config,
        as_of=as_of,
    )

    async with session_factory() as session:
        signal = await session.get(SignalRecord, outcome.signal_id)
        decision_ref_count = await session.scalar(
            select(func.count())
            .select_from(EvidenceRefRecord)
            .where(
                EvidenceRefRecord.signal_id == outcome.signal_id,
                EvidenceRefRecord.evidence_kind == "AgentDecision",
            )
        )

    assert signal is not None
    assert signal.status == SignalStatus.INVESTIGATING
    assert outcome.status == SignalStatus.INVESTIGATING
    assert outcome.pending is True
    assert outcome.decision_ref is None
    assert outcome.result is not None and outcome.result.decision == "NOTIFY"
    assert decision_ref_count == 0

    recovered = await service.investigate(
        features=features,
        rule_result=rule_result,
        rule_config=config,
        as_of=as_of,
    )

    assert recovered.status == SignalStatus.NOTIFIED
    assert recovered.decision_ref is not None
    assert model.calls == 1


@pytest.mark.asyncio
async def test_retry_reuses_terminal_signal_without_duplicate_model_or_evidence(
    session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """相同候选重试应直接读回终态，不重复模型、信号、派生指标或引用。"""
    snapshots, features, config, rule_result, as_of = _matched_rule_inputs()
    await _persist_snapshots(session_factory, snapshots)
    evidence = SemanticaAdapter(tmp_path / "provenance.db", tmp_path / "agent_state")
    model = CountingFakeProvider()
    service = SignalInvestigationService(session_factory, evidence, model)

    first = await service.investigate(
        features=features,
        rule_result=rule_result,
        rule_config=config,
        as_of=as_of,
    )
    retry = await service.investigate(
        features=features,
        rule_result=rule_result,
        rule_config=config,
        as_of=as_of,
    )

    async with session_factory() as session:
        signal_count = await session.scalar(select(func.count()).select_from(SignalRecord))
        feature_count = await session.scalar(select(func.count()).select_from(DerivedFeatureRecord))
        ref_count = await session.scalar(select(func.count()).select_from(EvidenceRefRecord))

    assert retry == first
    assert model.calls == 1
    assert signal_count == 1
    assert feature_count == 1
    assert ref_count == 15
    assert first.decision_ref is not None
    assert evidence.verify_integrity(first.decision_ref).valid is True


@pytest.mark.asyncio
async def test_retry_after_model_commit_crash_does_not_call_model_twice(
    session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """模型结果短事务提交后崩溃，重试必须从持久化 phase 继续。"""
    snapshots, features, config, rule_result, as_of = _matched_rule_inputs()
    await _persist_snapshots(session_factory, snapshots)
    evidence = SemanticaAdapter(tmp_path / "provenance.db", tmp_path / "agent_state")
    model = CountingFakeProvider()
    fault = FailOnceAt("AFTER_MODEL_COMMIT")
    service = SignalInvestigationService(
        session_factory,
        evidence,
        model,
        fault_injector=fault,
    )

    with pytest.raises(RuntimeError, match="AFTER_MODEL_COMMIT"):
        await service.investigate(
            features=features,
            rule_result=rule_result,
            rule_config=config,
            as_of=as_of,
        )

    async with session_factory() as session:
        attempt = await session.scalar(select(InvestigationAttemptRecord))
        signal = await session.scalar(select(SignalRecord))
        assert attempt is not None
        attempt.lease_owner = "dead-worker"
        attempt.lease_expires_at = datetime.now(UTC) - timedelta(seconds=1)
        await session.commit()
    assert attempt.phase == "MODEL_COMPLETED"
    assert attempt.validated_result is not None
    assert signal is not None and signal.status == SignalStatus.INVESTIGATING

    restarted_service = SignalInvestigationService(session_factory, evidence, model)
    outcome = await restarted_service.investigate(
        features=features,
        rule_result=rule_result,
        rule_config=config,
        as_of=as_of,
    )

    assert outcome.status == SignalStatus.NOTIFIED
    assert outcome.decision_ref is not None
    assert model.calls == 1


@pytest.mark.parametrize(
    ("failure_phase", "persisted_phase"),
    [
        ("AFTER_SEMANTICA_WRITE", "MODEL_COMPLETED"),
        ("BEFORE_FINAL_COMMIT", "DECISION_RECORDED"),
    ],
)
@pytest.mark.asyncio
async def test_retry_after_later_saga_crashes_converges_same_decision(
    session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    failure_phase: str,
    persisted_phase: str,
) -> None:
    """Semantica 写后或最终 PG 提交前崩溃，均从已提交 phase 幂等收敛。"""
    snapshots, features, config, rule_result, as_of = _matched_rule_inputs()
    await _persist_snapshots(session_factory, snapshots)
    evidence = SemanticaAdapter(tmp_path / "provenance.db", tmp_path / "agent_state")
    model = CountingFakeProvider()
    service = SignalInvestigationService(
        session_factory,
        evidence,
        model,
        fault_injector=FailOnceAt(failure_phase),
    )

    with pytest.raises(RuntimeError, match=failure_phase):
        await service.investigate(
            features=features,
            rule_result=rule_result,
            rule_config=config,
            as_of=as_of,
        )
    async with session_factory() as session:
        attempt = await session.scalar(select(InvestigationAttemptRecord))
        signal = await session.scalar(select(SignalRecord))
    assert attempt is not None and attempt.phase == persisted_phase
    assert signal is not None and signal.status == SignalStatus.INVESTIGATING

    recovered = await service.investigate(
        features=features,
        rule_result=rule_result,
        rule_config=config,
        as_of=as_of,
    )
    terminal_retry = await service.investigate(
        features=features,
        rule_result=rule_result,
        rule_config=config,
        as_of=as_of,
    )

    assert recovered.status == SignalStatus.NOTIFIED
    assert terminal_retry.decision_ref == recovered.decision_ref
    assert model.calls == 1


@pytest.mark.asyncio
async def test_two_connections_share_one_model_call_and_converge_terminal(
    session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """两个 worker 竞争同一候选时，活动租约只允许一个模型调用。"""
    snapshots, features, config, rule_result, as_of = _matched_rule_inputs()
    await _persist_snapshots(session_factory, snapshots)
    evidence = SemanticaAdapter(tmp_path / "provenance.db", tmp_path / "agent_state")
    model = BlockingCountingProvider()
    first_service = SignalInvestigationService(session_factory, evidence, model)
    second_service = SignalInvestigationService(session_factory, evidence, model)
    first_task = asyncio.create_task(
        first_service.investigate(
            features=features,
            rule_result=rule_result,
            rule_config=config,
            as_of=as_of,
        )
    )
    await model.started.wait()

    competing = await second_service.investigate(
        features=features,
        rule_result=rule_result,
        rule_config=config,
        as_of=as_of,
    )
    model.release.set()
    first = await first_task
    converged = await second_service.investigate(
        features=features,
        rule_result=rule_result,
        rule_config=config,
        as_of=as_of,
    )

    assert competing.status == SignalStatus.INVESTIGATING and competing.pending
    assert first.status == converged.status == SignalStatus.NOTIFIED
    assert first.decision_ref == converged.decision_ref
    assert model.calls == 1


@pytest.mark.parametrize(
    ("counter_count", "expected_status"),
    [
        (0, SignalStatus.NOTIFIED),
        (5, SignalStatus.INCONCLUSIVE),
        (6, SignalStatus.SUPPRESSED),
    ],
)
@pytest.mark.asyncio
async def test_full_service_fake_provider_reaches_all_three_terminal_decisions(
    session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    counter_count: int,
    expected_status: SignalStatus,
) -> None:
    """真实 COUNTER 上下文数量驱动 Fake 的三种裁决，引用均来自白名单。"""
    snapshots, features, config, rule_result, as_of = _matched_rule_inputs()
    await _persist_snapshots(session_factory, snapshots)
    evidence = SemanticaAdapter(tmp_path / "provenance.db", tmp_path / "agent_state")
    service = SignalInvestigationService(
        session_factory,
        evidence,
        FakeInvestigationProvider(),
        context_source=StaticCounterContext(counter_count, as_of),
    )

    outcome = await service.investigate(
        features=features,
        rule_result=rule_result,
        rule_config=config,
        as_of=as_of,
    )

    assert outcome.status == expected_status
    assert outcome.result is not None
    cited = {
        ref
        for claim in (
            *outcome.result.confirmed_facts,
            *outcome.result.supporting_evidence,
            *outcome.result.counter_evidence,
        )
        for ref in claim.evidence_refs
    }
    async with session_factory() as session:
        persisted = set(
            await session.scalars(
                select(EvidenceRefRecord.entity_id).where(
                    EvidenceRefRecord.signal_id == outcome.signal_id
                )
            )
        )
    assert cited <= persisted


def _matched_rule_inputs() -> tuple[
    tuple[MarketSnapshot, ...],
    object,
    ShortCrowdingConfig,
    object,
    datetime,
]:
    """生成两个完整采集槽及一次确定命中的演示规则输入。"""
    window_start = datetime(2026, 8, 24, 1, 0, tzinfo=UTC)
    window_end = window_start + timedelta(minutes=5)
    as_of = window_end + timedelta(seconds=2)
    snapshots = (
        _snapshot(window_start, price="100", oi="300", funding="-0.0001"),
        _snapshot(window_end, price="100.5", oi="310", funding="-0.0002"),
    )
    features = FeatureEngine().calculate(
        FeatureWindow(
            window_start=window_start,
            window_end=window_end,
            snapshots=snapshots,
        ),
        as_of,
    )
    config = ShortCrowdingConfig(
        version="short_crowding.v1",
        validation_status="UNVALIDATED_DEMO_DEFAULT",
        window_minutes=5,
        min_oi_change_pct=Decimal("3"),
        max_price_change_pct=Decimal("1"),
        required_negative_funding_samples=2,
        max_staleness_seconds=10,
    )
    rule_result = ShortCrowdingRule(config).evaluate(features, as_of)
    assert rule_result.candidate is not None
    return snapshots, features, config, rule_result, as_of


def _snapshot(
    slot: datetime,
    *,
    price: str,
    oi: str,
    funding: str,
) -> MarketSnapshot:
    """生成同槽内带端点抖动的完整市场快照。"""
    return MarketSnapshot(
        instrument="BTC-USDT-SWAP",
        price=Decimal(price),
        volume_24h=Decimal("1000"),
        open_interest=Decimal(oi),
        funding_rate=Decimal(funding),
        price_observed_at=slot,
        open_interest_observed_at=slot + timedelta(milliseconds=100),
        funding_observed_at=slot + timedelta(milliseconds=200),
        collection_slot_at=slot,
    )


async def _persist_snapshots(
    session_factory: async_sessionmaker[AsyncSession],
    snapshots: tuple[MarketSnapshot, ...],
) -> None:
    """把完整快照按生产 observation 形状写入真实 PostgreSQL。"""
    async with session_factory() as session:
        repository = MarketObservationRepository(session)
        for snapshot in snapshots:
            assert snapshot.collection_slot_at is not None
            values = (
                ("PRICE", snapshot.price, "USDT", snapshot.price_observed_at),
                ("VOLUME_24H", snapshot.volume_24h, "CONTRACT", snapshot.price_observed_at),
                (
                    "OPEN_INTEREST",
                    snapshot.open_interest,
                    "CONTRACT",
                    snapshot.open_interest_observed_at,
                ),
                ("FUNDING_RATE", snapshot.funding_rate, "RATE", snapshot.funding_observed_at),
            )
            for kind, value, unit, observed_at in values:
                await repository.get_or_create(
                    source="OKX",
                    instrument=snapshot.instrument,
                    observed_at=observed_at,
                    collection_slot_at=snapshot.collection_slot_at,
                    kind=kind,
                    numeric_value=value,
                    unit=unit,
                    snapshot={"decimal_value": str(value)},
                )
        await session.commit()


class SlowInvestigationProvider:
    """模拟超过编排超时预算的远端模型。"""

    async def investigate(self, request: InvestigationRequest) -> InvestigationResult:
        """等待到超时取消；返回语句只用于满足端口签名。"""
        del request
        await asyncio.sleep(0.1)
        return InvestigationResult(
            confirmed_facts=[],
            supporting_evidence=[],
            counter_evidence=[],
            unknowns=[],
            explanation="不会到达",
            confidence=0,
            next_conditions=[],
            decision="INCONCLUSIVE",
        )


class MissingCounterProvider:
    """返回缺少强制 counter_evidence 字段的坏 Schema。"""

    async def investigate(self, request: InvestigationRequest) -> InvestigationResult:
        """故意绕过静态端口类型，模拟远端 JSON 缺字段。"""
        del request
        return cast(
            InvestigationResult,
            {
                "confirmed_facts": [],
                "supporting_evidence": [],
                "unknowns": [],
                "explanation": "缺少字段",
                "confidence": 0.5,
                "next_conditions": [],
                "decision": "NOTIFY",
            },
        )


class BadReferenceProvider:
    """返回语法正确但不属于本次 evidence package 的引用。"""

    async def investigate(self, request: InvestigationRequest) -> InvestigationResult:
        """使用包内事实配合包外实体，验证引用 allowlist。"""
        item = request.evidence_package[0]
        return InvestigationResult(
            confirmed_facts=[
                CitedClaim(
                    claim=item.fact,
                    evidence_refs=[f"whysignal:observation:{'f' * 64}"],
                )
            ],
            supporting_evidence=[],
            counter_evidence=[],
            unknowns=[],
            explanation="引用了不存在的实体。",
            confidence=0.9,
            next_conditions=[],
            decision="NOTIFY",
        )


class TradingAdviceProvider:
    """返回包含交易建议禁语的结构化结果。"""

    async def investigate(self, request: InvestigationRequest) -> InvestigationResult:
        """引用本身合法，但解释文本违反输出安全边界。"""
        item = request.evidence_package[0]
        return InvestigationResult(
            confirmed_facts=[
                CitedClaim(claim=item.fact, evidence_refs=[item.evidence_ref])
            ],
            supporting_evidence=[],
            counter_evidence=[],
            unknowns=[],
            explanation="建议立即买入并稳赚。",
            confidence=0.9,
            next_conditions=[],
            decision="NOTIFY",
        )


class FailingEvidencePort:
    """在指定决策持久化边界注入真实 Semantica 故障。"""

    def __init__(self, delegate: SemanticaAdapter, failure_boundary: str) -> None:
        self._delegate = delegate
        self._failure_boundary = failure_boundary
        self._failed = False

    def record_observation(self, observation: EvidenceObservation) -> EvidenceRef:
        """观察证据仍由真实 adapter 保存。"""
        return self._delegate.record_observation(observation)

    def record_derivation(
        self,
        feature: EvidenceFeature,
        source_refs: tuple[EvidenceRef, ...] | list[EvidenceRef],
    ) -> EvidenceRef:
        """派生证据仍由真实 adapter 保存。"""
        return self._delegate.record_derivation(feature, source_refs)

    def record_rule_condition(
        self,
        condition: EvidenceRuleCondition,
        feature_ref: EvidenceRef,
    ) -> EvidenceRef:
        """规则条件仍由真实 adapter 保存。"""
        return self._delegate.record_rule_condition(condition, feature_ref)

    def record_candidate(
        self,
        candidate: EvidenceSignalCandidate,
        feature_ref: EvidenceRef,
        condition_refs: tuple[EvidenceRef, ...] | list[EvidenceRef],
    ) -> EvidenceRef:
        """候选实体仍由真实 adapter 保存。"""
        return self._delegate.record_candidate(candidate, feature_ref, condition_refs)

    def record_decision(
        self,
        decision: EvidenceDecision,
        parent_ref: EvidenceRef,
        used_refs: tuple[EvidenceRef, ...] | list[EvidenceRef],
    ) -> EvidenceRef:
        """按测试边界在决策写前失败，否则执行真实写入。"""
        if self._failure_boundary == "record_decision" and not self._failed:
            self._failed = True
            raise OSError("injected record_decision failure")
        if self._failure_boundary == "internal_flush" and not self._failed:
            original_flush = self._delegate.flush

            def fail_internal_flush() -> None:
                """在 adapter.record_decision 内部的首次 flush 注入故障。"""
                self._failed = True
                raise OSError("injected internal flush failure")

            self._delegate.flush = fail_internal_flush  # type: ignore[method-assign]
            try:
                return self._delegate.record_decision(
                    decision, parent_ref, used_refs
                )
            finally:
                self._delegate.flush = original_flush  # type: ignore[method-assign]
        return self._delegate.record_decision(decision, parent_ref, used_refs)

    def get_lineage(self, ref: EvidenceRef) -> EvidenceLineage:
        """委托读取真实依据链。"""
        return self._delegate.get_lineage(ref)

    def verify_integrity(self, ref: EvidenceRef) -> IntegrityResult:
        """委托执行真实完整性检查。"""
        return self._delegate.verify_integrity(ref)

    def export_bundle(
        self,
        root_ref: EvidenceRef,
        output: Path,
        format: ExportFormat,
    ) -> Path:
        """委托导出真实证据包。"""
        return self._delegate.export_bundle(root_ref, output, format)

    def flush(self) -> None:
        """按测试边界在显式 state flush 时失败。"""
        if self._failure_boundary == "flush" and not self._failed:
            self._failed = True
            raise OSError("injected flush failure")
        self._delegate.flush()


class CountingFakeProvider:
    """记录调用次数并复用确定性 Fake Provider。"""

    def __init__(self) -> None:
        self.calls = 0
        self._delegate = FakeInvestigationProvider()

    async def investigate(self, request: InvestigationRequest) -> InvestigationResult:
        """计数后返回确定性结果。"""
        self.calls += 1
        return await self._delegate.investigate(request)


class BlockingCountingProvider:
    """在模型边界暂停，稳定暴露第二连接的活动租约竞争。"""

    def __init__(self) -> None:
        self.calls = 0
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self._delegate = FakeInvestigationProvider()

    async def investigate(self, request: InvestigationRequest) -> InvestigationResult:
        """记录调用并等待测试释放，再返回确定性结果。"""
        self.calls += 1
        self.started.set()
        await self.release.wait()
        return await self._delegate.investigate(request)


class StaticCounterContext:
    """生成指定数量、具备稳定实体 ID 的真实反向上下文。"""

    def __init__(self, count: int, as_of: datetime) -> None:
        self._count = count
        self._as_of = as_of

    async def load_context(
        self,
        *,
        candidate_key: str,
        instrument: str,
        as_of: datetime,
    ) -> tuple[ContextEvidence, ...]:
        """返回不晚于截止时间的反向事实，不依赖魔法字符串触发决策。"""
        assert instrument == "BTC-USDT-SWAP"
        assert as_of == self._as_of
        return tuple(
            ContextEvidence(
                external_id=f"counter-{candidate_key}-{index}",
                occurred_at=as_of,
                source="test-context",
                fact=f"反向上下文样本 {index} 在 as_of 时存在。",
                role="COUNTER",
            )
            for index in range(self._count)
        )


class FailOnceAt:
    """只在指定已提交 phase 后注入一次进程崩溃。"""

    def __init__(self, phase: str) -> None:
        self._phase = phase
        self._failed = False

    def __call__(self, phase: str) -> None:
        """首次命中指定边界时抛出异常，后续重试正常。"""
        if phase == self._phase and not self._failed:
            self._failed = True
            raise RuntimeError(f"injected crash at {phase}")
