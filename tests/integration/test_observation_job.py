import asyncio
import os
from collections.abc import AsyncIterator
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
import pytest_asyncio
from sqlalchemy import func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from whysignal.agent.fake_provider import FakeInvestigationProvider
from whysignal.evidence.models import EvidenceKind, EvidenceRef
from whysignal.evidence.post_decision import PostDecisionEvidenceService
from whysignal.evidence.semantica_adapter import SemanticaAdapter
from whysignal.features.engine import FeatureEngine
from whysignal.features.models import FeatureWindow
from whysignal.market.collector import MarketCollectionFailed, MarketCollector
from whysignal.market.models import MarketDataError, MarketSnapshot
from whysignal.notifications.models import NotificationReceipt, SignalNotificationCard
from whysignal.notifications.service import NotificationService
from whysignal.persistence.models import (
    EvidenceRefRecord,
    InvestigationAttemptRecord,
    MarketObservationRecord,
    NotificationAttemptRecord,
    PostDecisionEvidenceOutboxRecord,
    SignalOutcomeRecord,
    SignalRecord,
)
from whysignal.persistence.repositories import (
    MarketObservationIdempotencyConflict,
    MarketObservationRepository,
)
from whysignal.replay.service import EvaluationService
from whysignal.rules.models import ShortCrowdingConfig
from whysignal.rules.short_crowding import ShortCrowdingRule
from whysignal.signals.models import SignalStatus
from whysignal.signals.service import SignalInvestigationService
from whysignal.worker.jobs import (
    ObservationJob,
    PostgresAdvisoryLock,
    TransactionalMarketObservationWriter,
)
from whysignal.worker.scheduler import ObservationScheduler, SchedulerStopped


@pytest_asyncio.fixture
async def session_factory() -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    """连接 55432 的真实隔离 PostgreSQL，并清理完整业务闭环数据。"""
    database_url = os.getenv("WHYSIGNAL_TEST_DATABASE_URL")
    if database_url is None:
        pytest.skip("需要 WHYSIGNAL_TEST_DATABASE_URL 才能运行 observation job 集成测试")
    url = make_url(database_url)
    if url.port != 55432 or not (url.database or "").startswith("whysignal_test"):
        pytest.fail("job 测试只允许连接 55432 的 whysignal_test 隔离库")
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
async def test_same_as_of_twice_creates_one_signal_and_one_successful_notification(
    session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """完整闭环重复运行同一 as_of 时，候选和成功飞书通知都只能有一条。"""
    first_slot = datetime(2026, 8, 24, 12, 0, tzinfo=UTC)
    as_of = first_slot + timedelta(minutes=5)
    writer = TransactionalMarketObservationWriter(session_factory)
    first_collector = MarketCollector(
        StaticMarketDataPort(_snapshot(first_slot, price="100", oi="300")),
        writer,
        clock=lambda: first_slot,
    )
    await first_collector.collect(first_slot)

    evidence = SemanticaAdapter(
        tmp_path / "provenance.db",
        tmp_path / "agent_state",
    )
    investigation = SignalInvestigationService(
        session_factory,
        evidence,
        FakeInvestigationProvider(),
    )
    webhook = SuccessfulWebhook()
    notification = NotificationService(
        session_factory,
        webhook,
        web_base_url="https://whysignal.example",
    )
    job = ObservationJob(
        session_factory=session_factory,
        collector=MarketCollector(
            StaticMarketDataPort(_snapshot(as_of, price="100.5", oi="310")),
            writer,
            clock=lambda: as_of,
        ),
        feature_engine=FeatureEngine(),
        rule_config=_rule_config(),
        investigation_service=investigation,
        notification_service=notification,
    )

    first = await job.run(as_of)
    retry = await job.run(as_of)

    async with session_factory() as session:
        signal_count = await session.scalar(select(func.count()).select_from(SignalRecord))
        success_count = await session.scalar(
            select(func.count())
            .select_from(NotificationAttemptRecord)
            .where(NotificationAttemptRecord.status == "SUCCEEDED")
        )
    assert first.status == "COMPLETED"
    assert retry.status == "COMPLETED"
    assert first.signal_id == retry.signal_id
    assert signal_count == 1
    assert success_count == 1
    assert webhook.calls == 1


@pytest.mark.asyncio
async def test_live_job_separates_closed_slot_from_atomic_snapshot_cutoff(
    session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """端点毫秒抖动晚于计划槽时仍成窗，但 snapshot cutoff 之后的数据不可见。"""
    first_slot = datetime(2026, 8, 24, 12, 10, tzinfo=UTC)
    scheduled_slot = first_slot + timedelta(minutes=5)
    first = _jittered_snapshot(first_slot, price="100", oi="300")
    latest = _jittered_snapshot(scheduled_slot, price="100.5", oi="310")
    writer = TransactionalMarketObservationWriter(session_factory)
    await MarketCollector(
        StaticMarketDataPort(first),
        writer,
        clock=lambda: first_slot + timedelta(seconds=1),
    ).collect(first_slot)

    # 该行位于同一 scheduled slot，却晚于本次四组件最大 observed_at。
    # 若实现错误地使用 wall clock 放宽可见性，就会形成重复 PRICE 并失败关闭。
    async with session_factory() as session, session.begin():
        await MarketObservationRepository(session).get_or_create(
            source="FUTURE_TEST_SOURCE",
            instrument="BTC-USDT-SWAP",
            observed_at=scheduled_slot + timedelta(milliseconds=500),
            collection_slot_at=scheduled_slot,
            kind="PRICE",
            numeric_value=Decimal("999999"),
            unit="USDT",
            snapshot={"purpose": "cutoff mutation probe"},
        )

    evidence = SemanticaAdapter(
        tmp_path / "cutoff-provenance.db",
        tmp_path / "cutoff-agent-state",
    )
    job = ObservationJob(
        session_factory=session_factory,
        collector=MarketCollector(
            StaticMarketDataPort(latest),
            writer,
            clock=lambda: scheduled_slot + timedelta(seconds=1),
        ),
        feature_engine=FeatureEngine(),
        rule_config=_rule_config(),
        investigation_service=SignalInvestigationService(
            session_factory,
            evidence,
            FakeInvestigationProvider(),
        ),
        notification_service=NotificationService(
            session_factory,
            None,
            web_base_url="https://whysignal.example",
        ),
    )

    result = await job.run(scheduled_slot)

    assert result.status == "COMPLETED"
    assert result.stage == "completed"
    assert result.signal_id is not None


@pytest.mark.asyncio
async def test_live_job_keeps_closed_slot_when_data_cutoff_precedes_schedule(
    session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """上游事件时间略早于计划槽时，槽位仍闭合且只能按事件 cutoff 过滤数据。"""
    first_slot = datetime(2026, 8, 24, 12, 20, tzinfo=UTC)
    scheduled_slot = first_slot + timedelta(minutes=5)
    writer = TransactionalMarketObservationWriter(session_factory)
    await MarketCollector(
        StaticMarketDataPort(_early_snapshot(first_slot, price="100", oi="300")),
        writer,
        clock=lambda: first_slot,
    ).collect(first_slot)
    evidence = SemanticaAdapter(
        tmp_path / "early-cutoff-provenance.db",
        tmp_path / "early-cutoff-state",
    )
    job = ObservationJob(
        session_factory=session_factory,
        collector=MarketCollector(
            StaticMarketDataPort(_early_snapshot(scheduled_slot, price="100.5", oi="310")),
            writer,
            clock=lambda: scheduled_slot,
        ),
        feature_engine=FeatureEngine(),
        rule_config=_rule_config(),
        investigation_service=SignalInvestigationService(
            session_factory,
            evidence,
            FakeInvestigationProvider(),
        ),
        notification_service=NotificationService(
            session_factory,
            None,
            web_base_url="https://whysignal.example",
        ),
    )

    result = await job.run(scheduled_slot)

    assert result.status == "COMPLETED"
    assert result.signal_id is not None


@pytest.mark.asyncio
async def test_live_job_recovers_due_evaluation_without_replay_dataset(
    session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """真实采集产生的 NOTIFIED 信号应在到期轮次从 PG 推进为 EVALUATED。"""
    first_slot = datetime(2026, 8, 24, 17, 0, tzinfo=UTC)
    candidate_slot = first_slot + timedelta(minutes=5)
    due_slot = candidate_slot + timedelta(minutes=25)
    writer = TransactionalMarketObservationWriter(session_factory)
    await MarketCollector(
        StaticMarketDataPort(_snapshot(first_slot, price="100", oi="300")),
        writer,
        clock=lambda: first_slot,
    ).collect(first_slot)
    evidence = SemanticaAdapter(
        tmp_path / "live-evaluation-provenance.db",
        tmp_path / "live-evaluation-state",
    )
    investigation = SignalInvestigationService(
        session_factory,
        evidence,
        FakeInvestigationProvider(),
    )
    notification = NotificationService(
        session_factory,
        None,
        web_base_url="https://whysignal.example",
    )
    post_decision = PostDecisionEvidenceService(session_factory, evidence)
    evaluation = EvaluationService(session_factory, evidence, post_decision)
    candidate_job = ObservationJob(
        session_factory=session_factory,
        collector=MarketCollector(
            StaticMarketDataPort(_snapshot(candidate_slot, price="100.5", oi="310")),
            writer,
            clock=lambda: candidate_slot,
        ),
        feature_engine=FeatureEngine(),
        rule_config=_rule_config(),
        investigation_service=investigation,
        notification_service=notification,
        evaluation_service=evaluation,
        post_decision_service=post_decision,
    )
    candidate_result = await candidate_job.run(candidate_slot)
    assert candidate_result.signal_id is not None

    for offset, price in ((10, "100"), (15, "99"), (20, "98"), (25, "97")):
        slot = first_slot + timedelta(minutes=offset)
        await MarketCollector(
            StaticMarketDataPort(_snapshot(slot, price=price, oi="310")),
            writer,
            clock=lambda slot=slot: slot,
        ).collect(slot)
    # 到期窗口之外的价格即使已写入，也不得绑定到本次 Outcome。
    future_slot = due_slot + timedelta(minutes=5)
    await MarketCollector(
        StaticMarketDataPort(_snapshot(future_slot, price="999", oi="310")),
        writer,
        clock=lambda: future_slot,
    ).collect(future_slot)
    # 先落到期槽，随后直接从真实 PG 篡改 Candidate binding 做 mutation 验证。
    await MarketCollector(
        StaticMarketDataPort(_snapshot(due_slot, price="96", oi="310")),
        writer,
        clock=lambda: due_slot,
    ).collect(due_slot)
    async with session_factory() as session:
        attempt = await session.scalar(
            select(InvestigationAttemptRecord).where(
                InvestigationAttemptRecord.signal_id == candidate_result.signal_id
            )
        )
    assert attempt is not None
    original_plan = deepcopy(attempt.evidence_plan)
    for field_name, invalid_value in (
        ("instrument", "ETH-USDT-SWAP"),
        ("window_end", due_slot.isoformat()),
    ):
        async with session_factory() as session, session.begin():
            persisted_attempt = await session.get(InvestigationAttemptRecord, attempt.id)
            assert persisted_attempt is not None
            persisted_attempt.evidence_plan = _mutated_candidate_plan(
                original_plan,
                field_name,
                invalid_value,
            )
        with pytest.raises(RuntimeError, match="EVALUATION_CANDIDATE_BINDING_INVALID"):
            await evaluation.evaluate(
                signal_id=candidate_result.signal_id,
                evaluation_as_of=due_slot,
            )
        async with session_factory() as session:
            outcome_count = await session.scalar(
                select(func.count()).select_from(SignalOutcomeRecord)
            )
        assert outcome_count == 0
    async with session_factory() as session, session.begin():
        persisted_attempt = await session.get(InvestigationAttemptRecord, attempt.id)
        assert persisted_attempt is not None
        persisted_attempt.evidence_plan = original_plan
    due_job = ObservationJob(
        session_factory=session_factory,
        collector=MarketCollector(
            StaticMarketDataPort(_snapshot(due_slot, price="96", oi="310")),
            writer,
            clock=lambda: due_slot,
        ),
        feature_engine=FeatureEngine(),
        rule_config=_rule_config(),
        investigation_service=investigation,
        notification_service=notification,
        evaluation_service=evaluation,
        post_decision_service=post_decision,
    )

    due_result = await due_job.run(due_slot)

    async with session_factory() as session:
        signal = await session.get(SignalRecord, candidate_result.signal_id)
        outcome = await session.scalar(
            select(SignalOutcomeRecord).where(
                SignalOutcomeRecord.signal_id == candidate_result.signal_id
            )
        )
        outbox = await session.scalar(
            select(PostDecisionEvidenceOutboxRecord).where(
                PostDecisionEvidenceOutboxRecord.aggregate_kind == "OUTCOME"
            )
        )
        outcome_ref = await session.scalar(
            select(EvidenceRefRecord).where(
                EvidenceRefRecord.signal_id == candidate_result.signal_id,
                EvidenceRefRecord.evidence_kind == EvidenceKind.OUTCOME.value,
            )
        )
    assert due_result.status == "COMPLETED"
    assert signal is not None and signal.status == SignalStatus.EVALUATED
    assert outcome is not None and outcome.evaluation_window_end == due_slot
    assert outcome.snapshot["snapshot_slots"][-1] == due_slot.isoformat()
    assert future_slot.isoformat() not in outcome.snapshot["snapshot_slots"]
    assert outbox is not None and outbox.status == "RECORDED"
    assert outcome_ref is not None and evidence.verify_integrity(
        EvidenceRef(
            entity_id=outcome_ref.entity_id,
            kind=EvidenceKind(outcome_ref.evidence_kind),
            occurred_at=outcome_ref.occurred_at,
            content_hash=outcome_ref.content_hash,
        )
    ).valid


def _jittered_snapshot(slot: datetime, *, price: str, oi: str) -> MarketSnapshot:
    """生成四个组件均晚于计划槽、且各自毫秒时间不同的完整快照。"""
    return MarketSnapshot(
        instrument="BTC-USDT-SWAP",
        price=Decimal(price),
        volume_24h=Decimal("1000"),
        open_interest=Decimal(oi),
        funding_rate=Decimal("-0.0001"),
        price_observed_at=slot + timedelta(milliseconds=1),
        volume_observed_at=slot + timedelta(milliseconds=2),
        open_interest_observed_at=slot + timedelta(milliseconds=3),
        funding_observed_at=slot + timedelta(milliseconds=4),
        collection_slot_at=slot,
    )


@pytest.mark.parametrize("failed_insert", [1, 2, 3, 4])
@pytest.mark.asyncio
async def test_atomic_snapshot_rolls_back_every_partial_insert_and_records_gap(
    session_factory: async_sessionmaker[AsyncSession],
    failed_insert: int,
) -> None:
    """任一组件写入后故障都必须回滚为零，并用独立事务留下一个 gap。"""
    slot = datetime(2026, 8, 24, 12, 20, tzinfo=UTC)

    def fail_after_insert(index: int, phase: str) -> None:
        """在参数指定的组件 insert 后制造持久化故障。"""
        if phase == "AFTER_INSERT" and index == failed_insert:
            raise OSError(f"injected insert failure {index}")

    writer = TransactionalMarketObservationWriter(
        session_factory,
        fault_injector=fail_after_insert,
    )
    collector = MarketCollector(
        StaticMarketDataPort(_snapshot(slot, price="100", oi="300")),
        writer,
        clock=lambda: slot,
    )

    with pytest.raises(MarketCollectionFailed, match="PERSISTENCE_ERROR"):
        await collector.collect(slot)

    async with session_factory() as session:
        kinds = tuple(
            await session.scalars(
                select(MarketObservationRecord.kind).order_by(MarketObservationRecord.kind)
            )
        )
    assert kinds == ("COLLECTION_GAP",)


@pytest.mark.asyncio
async def test_atomic_snapshot_commit_failure_rolls_back_four_rows_before_gap(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """真实 PG deferred constraint 在 commit 失败时也不得留下部分 snapshot。"""
    slot = datetime(2026, 8, 24, 12, 25, tzinfo=UTC)
    async with session_factory() as session, session.begin():
        await session.execute(
            text("CREATE TABLE test_allowed_market_values (value numeric PRIMARY KEY)")
        )
        await session.execute(
            text(
                "INSERT INTO test_allowed_market_values(value) VALUES (100), (1000), (300)"
            )
        )
        await session.execute(
            text(
                "ALTER TABLE market_observations ADD CONSTRAINT "
                "test_market_value_commit_failure FOREIGN KEY (numeric_value) "
                "REFERENCES test_allowed_market_values(value) "
                "DEFERRABLE INITIALLY DEFERRED"
            )
        )
    try:
        collector = MarketCollector(
            StaticMarketDataPort(_snapshot(slot, price="100", oi="300")),
            TransactionalMarketObservationWriter(session_factory),
            clock=lambda: slot,
        )

        with pytest.raises(MarketCollectionFailed, match="PERSISTENCE_ERROR"):
            await collector.collect(slot)

        async with session_factory() as session:
            kinds = tuple(await session.scalars(select(MarketObservationRecord.kind)))
        assert kinds == ("COLLECTION_GAP",)
    finally:
        async with session_factory() as session, session.begin():
            await session.execute(
                text(
                    "ALTER TABLE market_observations DROP CONSTRAINT "
                    "IF EXISTS test_market_value_commit_failure"
                )
            )
            await session.execute(text("DROP TABLE IF EXISTS test_allowed_market_values"))


@pytest.mark.asyncio
async def test_atomic_snapshot_retry_and_concurrent_conflict_converge_to_four_rows(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """相同重试只保留四行；并发不同内容只能有一个完整胜者。"""
    first_slot = datetime(2026, 8, 24, 12, 30, tzinfo=UTC)
    writer = TransactionalMarketObservationWriter(session_factory)
    snapshot = _snapshot(first_slot, price="100", oi="300")

    await asyncio.gather(writer.write_snapshot(snapshot), writer.write_snapshot(snapshot))
    await writer.write_snapshot(snapshot)

    second_slot = first_slot + timedelta(minutes=5)
    competing_results = await asyncio.gather(
        writer.write_snapshot(_snapshot(second_slot, price="101", oi="310")),
        writer.write_snapshot(_snapshot(second_slot, price="102", oi="320")),
        return_exceptions=True,
    )

    async with session_factory() as session:
        counts = tuple(
            await session.execute(
                select(
                    MarketObservationRecord.collection_slot_at,
                    func.count(MarketObservationRecord.id),
                )
                .where(MarketObservationRecord.kind != "COLLECTION_GAP")
                .group_by(MarketObservationRecord.collection_slot_at)
                .order_by(MarketObservationRecord.collection_slot_at)
            )
        )
    assert [count for _, count in counts] == [4, 4]
    assert (
        sum(
            isinstance(item, MarketObservationIdempotencyConflict)
            for item in competing_results
        )
        == 1
    )


@pytest.mark.asyncio
async def test_job_recovers_notified_delivery_before_new_collection(
    session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """即使本轮采集失败，既有 NOTIFIED 无成功投递时也应先进入恢复队列。"""
    as_of = datetime(2026, 8, 24, 12, 30, tzinfo=UTC)
    async with session_factory() as session:
        signal = SignalRecord(
            idempotency_key="7" * 64,
            instrument="BTC-USDT-SWAP",
            rule_version="short_crowding.v1",
            window_start=as_of - timedelta(minutes=5),
            window_end=as_of,
            status="NOTIFIED",
            summary="待恢复通知的站内信号",
            score=1.0,
            snapshot=_notified_snapshot(as_of),
        )
        session.add(signal)
        await session.commit()
    evidence = SemanticaAdapter(
        tmp_path / "recovery-provenance.db",
        tmp_path / "recovery-agent-state",
    )
    webhook = SuccessfulWebhook()
    notification = NotificationService(
        session_factory,
        webhook,
        web_base_url="https://whysignal.example",
        clock=lambda: as_of,
    )
    job = ObservationJob(
        session_factory=session_factory,
        collector=MarketCollector(
            AlwaysFailMarketDataPort(),
            TransactionalMarketObservationWriter(session_factory),
            clock=lambda: as_of,
        ),
        feature_engine=FeatureEngine(),
        rule_config=_rule_config(),
        investigation_service=SignalInvestigationService(
            session_factory,
            evidence,
            FakeInvestigationProvider(),
        ),
        notification_service=notification,
    )

    result = await job.run(as_of)

    async with session_factory() as session:
        success_count = await session.scalar(
            select(func.count())
            .select_from(NotificationAttemptRecord)
            .where(NotificationAttemptRecord.status == "SUCCEEDED")
        )
    assert result.status == "FAILED" and result.stage == "collect"
    assert webhook.calls == 1
    assert success_count == 1


def _notified_snapshot(as_of: datetime) -> dict[str, object]:
    """构造生产卡片可严格校验的 NOTIFIED 快照。"""
    observed_at = as_of - timedelta(seconds=2)
    return {
        "as_of": as_of.isoformat(),
        "validation_status": "UNVALIDATED_DEMO_DEFAULT",
        "rule_config": {
            "validation_status": "UNVALIDATED_DEMO_DEFAULT",
            "max_staleness_seconds": 5,
        },
        "feature": {
            "latest_observed_at": observed_at.isoformat(),
            "latest_snapshot_oldest_component_at": observed_at.isoformat(),
        },
        "investigation_result": {
            "confirmed_facts": [
                {
                    "claim": "OI 在窗口内上升。",
                    "evidence_refs": [f"whysignal:observation:{'1' * 64}"],
                }
            ],
            "supporting_evidence": [],
            "counter_evidence": [],
            "unknowns": ["外部事件影响未知"],
            "explanation": "当前形成值得观察的候选。",
            "confidence": 0.75,
            "next_conditions": ["继续观察 OI"],
            "decision": "NOTIFY",
        },
    }


class StaticMarketDataPort:
    """为 job 提供确定性公开行情快照。"""

    def __init__(self, snapshot: MarketSnapshot) -> None:
        self._snapshot = snapshot

    async def fetch_snapshot(self, instrument: str, as_of: datetime) -> MarketSnapshot:
        """断言唯一标的和测试截止时间后返回固定快照。"""
        assert instrument == "BTC-USDT-SWAP"
        assert as_of.tzinfo is UTC
        return self._snapshot


class SuccessfulWebhook:
    """只记录真实服务是否越过飞书 HTTP 边界。"""

    def __init__(self) -> None:
        self.calls = 0

    async def send(
        self, card: SignalNotificationCard, *, attempt_id: str
    ) -> NotificationReceipt:
        """返回稳定成功回执。"""
        del card
        self.calls += 1
        return NotificationReceipt(
            provider_message_id=f"om_{attempt_id}",
            delivered_at=datetime(2026, 8, 24, 12, 6, tzinfo=UTC),
            http_status=200,
        )


def _snapshot(slot: datetime, *, price: str, oi: str) -> MarketSnapshot:
    """生成新鲜、完整且命中演示规则的 BTC 快照。"""
    return MarketSnapshot(
        instrument="BTC-USDT-SWAP",
        price=Decimal(price),
        volume_24h=Decimal("1000"),
        open_interest=Decimal(oi),
        funding_rate=Decimal("-0.0001"),
        price_observed_at=slot,
        open_interest_observed_at=slot,
        funding_observed_at=slot,
        collection_slot_at=slot,
    )


def _early_snapshot(slot: datetime, *, price: str, oi: str) -> MarketSnapshot:
    """构造四组件均早于 scheduled slot、但在毫秒级偏差内的完整快照。"""
    return MarketSnapshot(
        instrument="BTC-USDT-SWAP",
        price=Decimal(price),
        volume_24h=Decimal("1000"),
        open_interest=Decimal(oi),
        funding_rate=Decimal("-0.0001"),
        price_observed_at=slot - timedelta(milliseconds=4),
        volume_observed_at=slot - timedelta(milliseconds=3),
        open_interest_observed_at=slot - timedelta(milliseconds=2),
        funding_observed_at=slot - timedelta(milliseconds=1),
        collection_slot_at=slot,
    )


def _mutated_candidate_plan(
    original: dict[str, object],
    field_name: str,
    invalid_value: str,
) -> dict[str, object]:
    """复制 evidence plan，并只篡改唯一 Candidate 的一个绑定字段。"""
    mutated = deepcopy(original)
    entries = mutated.get("entries")
    assert isinstance(entries, list)
    candidates = [
        item for item in entries if isinstance(item, dict) and item.get("kind") == "SignalCandidate"
    ]
    assert len(candidates) == 1
    domain = candidates[0].get("domain")
    assert isinstance(domain, dict)
    metadata = domain.get("metadata")
    assert isinstance(metadata, dict)
    candidate = metadata.get("candidate")
    assert isinstance(candidate, dict)
    candidate[field_name] = invalid_value
    return mutated


def _rule_config() -> ShortCrowdingConfig:
    """使用显式未验证演示阈值，只覆盖五分钟双样本窗口。"""
    return ShortCrowdingConfig(
        version="short_crowding.v1",
        validation_status="UNVALIDATED_DEMO_DEFAULT",
        window_minutes=5,
        min_oi_change_pct=Decimal("3"),
        max_price_change_pct=Decimal("1"),
        required_negative_funding_samples=2,
        max_staleness_seconds=5,
    )


@pytest.mark.asyncio
async def test_two_job_instances_use_database_advisory_lock(
    session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """两个实例重叠执行时，只有持有 PostgreSQL advisory lock 的实例进入采集。"""
    first_slot = datetime(2026, 8, 24, 13, 0, tzinfo=UTC)
    as_of = first_slot + timedelta(minutes=5)
    writer = TransactionalMarketObservationWriter(session_factory)
    await MarketCollector(
        StaticMarketDataPort(_snapshot(first_slot, price="100", oi="300")),
        writer,
        clock=lambda: first_slot,
    ).collect(first_slot)
    evidence = SemanticaAdapter(
        tmp_path / "locked-provenance.db",
        tmp_path / "locked-agent-state",
    )
    investigation = SignalInvestigationService(
        session_factory,
        evidence,
        FakeInvestigationProvider(),
    )
    webhook = SuccessfulWebhook()
    notification = NotificationService(
        session_factory,
        webhook,
        web_base_url="https://whysignal.example",
    )
    blocking_port = BlockingMarketDataPort(_snapshot(as_of, price="100.5", oi="310"))
    first_job = ObservationJob(
        session_factory=session_factory,
        collector=MarketCollector(blocking_port, writer, clock=lambda: as_of),
        feature_engine=FeatureEngine(),
        rule_config=_rule_config(),
        investigation_service=investigation,
        notification_service=notification,
    )
    second_job = ObservationJob(
        session_factory=session_factory,
        collector=MarketCollector(
            StaticMarketDataPort(_snapshot(as_of, price="100.5", oi="310")),
            writer,
            clock=lambda: as_of,
        ),
        feature_engine=FeatureEngine(),
        rule_config=_rule_config(),
        investigation_service=investigation,
        notification_service=notification,
    )

    first_task = asyncio.create_task(first_job.run(as_of))
    await asyncio.wait_for(blocking_port.started.wait(), timeout=2)
    competing = await second_job.run(as_of)
    blocking_port.release.set()
    completed = await asyncio.wait_for(first_task, timeout=20)

    assert competing.status == "SKIPPED_LOCKED"
    assert competing.stage == "lock"
    assert completed.status == "COMPLETED"
    assert blocking_port.calls == 1
    assert webhook.calls == 1


@pytest.mark.asyncio
async def test_advisory_lock_acquire_cancellation_releases_real_pg_session_lock(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """PG 已返回加锁成功但 task 被取消时，局部 session 必须 unlock 并关闭。"""
    key = 0x575359474E41FF
    wrapped = CancellationAfterAcquireSession(session_factory())
    lock = PostgresAdvisoryLock(lambda: wrapped, key=key)  # type: ignore[arg-type]
    acquiring = asyncio.create_task(lock.acquire())
    await asyncio.wait_for(wrapped.acquired.wait(), timeout=2)
    acquiring.cancel()

    with pytest.raises(asyncio.CancelledError):
        await acquiring

    probe = PostgresAdvisoryLock(session_factory, key=key)
    assert await asyncio.wait_for(probe.acquire(), timeout=2) is True
    await probe.release()
    assert wrapped.closed is True


class CancellationAfterAcquireSession:
    """真实获得 PG advisory lock 后制造可取消窗口的 AsyncSession 包装。"""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session
        self.acquired = asyncio.Event()
        self.closed = False
        self._first_scalar = True

    async def scalar(self, statement: object, params: object = None) -> object:
        """首次 scalar 获锁后挂起；unlock scalar 直接委托真实连接。"""
        if self._first_scalar:
            self._first_scalar = False
            result = await self._session.scalar(statement, params)  # type: ignore[arg-type]
            self.acquired.set()
            await asyncio.Event().wait()
            return result
        return await self._session.scalar(statement, params)  # type: ignore[arg-type]

    async def close(self) -> None:
        """记录并关闭真实 session。"""
        self.closed = True
        await self._session.close()


class BlockingMarketDataPort:
    """让首个实例持锁停在真实采集边界，供第二实例竞争。"""

    def __init__(self, snapshot: MarketSnapshot) -> None:
        self._snapshot = snapshot
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.calls = 0

    async def fetch_snapshot(self, instrument: str, as_of: datetime) -> MarketSnapshot:
        """暴露已进入信号，并在测试许可后返回快照。"""
        assert instrument == "BTC-USDT-SWAP"
        assert as_of.tzinfo is UTC
        self.calls += 1
        self.started.set()
        await self.release.wait()
        return self._snapshot


@pytest.mark.asyncio
async def test_job_resumes_pending_investigation_before_new_collection(
    session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """Semantica pending outbox 即使新采集失败也必须恢复并仅通知一次。"""
    first_slot = datetime(2026, 8, 24, 14, 0, tzinfo=UTC)
    as_of = first_slot + timedelta(minutes=5)
    snapshots = (
        _snapshot(first_slot, price="100", oi="300"),
        _snapshot(as_of, price="100.5", oi="310"),
    )
    writer = TransactionalMarketObservationWriter(session_factory)
    for snapshot in snapshots:
        assert snapshot.collection_slot_at is not None
        await MarketCollector(
            StaticMarketDataPort(snapshot),
            writer,
            clock=lambda snapshot=snapshot: snapshot.collection_slot_at,  # type: ignore[return-value]
        ).collect(snapshot.collection_slot_at)
    config = _rule_config()
    features = FeatureEngine().calculate(
        FeatureWindow(first_slot, as_of, snapshots),
        as_of,
    )
    rule_result = ShortCrowdingRule(config).evaluate(features, as_of)
    evidence = FailOnceDecisionEvidence(
        SemanticaAdapter(
            tmp_path / "pending-provenance.db",
            tmp_path / "pending-agent-state",
        )
    )
    investigation = SignalInvestigationService(
        session_factory,
        evidence,  # type: ignore[arg-type] - 故障只位于 Semantica 决策边界
        FakeInvestigationProvider(),
    )
    pending = await investigation.investigate(
        features=features,
        rule_result=rule_result,
        rule_config=config,
        as_of=as_of,
    )
    assert pending.pending is True
    assert pending.status is SignalStatus.INVESTIGATING
    webhook = SuccessfulWebhook()
    job = ObservationJob(
        session_factory=session_factory,
        collector=MarketCollector(
            AlwaysFailMarketDataPort(),
            writer,
            clock=lambda: as_of + timedelta(minutes=5),
        ),
        feature_engine=FeatureEngine(),
        rule_config=config,
        investigation_service=investigation,
        notification_service=NotificationService(
            session_factory,
            webhook,
            web_base_url="https://whysignal.example",
        ),
    )

    job_result = await job.run(as_of + timedelta(minutes=5))

    async with session_factory() as session:
        signal = await session.get(SignalRecord, pending.signal_id)
        success_count = await session.scalar(
            select(func.count())
            .select_from(NotificationAttemptRecord)
            .where(NotificationAttemptRecord.status == "SUCCEEDED")
        )
    assert job_result.status == "FAILED"
    assert job_result.stage == "collect"
    assert signal is not None and signal.status == "NOTIFIED"
    assert success_count == 1
    assert webhook.calls == 1


class FailOnceDecisionEvidence:
    """第一次 AgentDecision 写入失败，其他调用委托真实临时 Semantica。"""

    def __init__(self, delegate: SemanticaAdapter) -> None:
        self._delegate = delegate
        self._failed = False

    def __getattr__(self, name: str) -> object:
        """除决策故障点外复用真实 adapter 行为。"""
        return getattr(self._delegate, name)

    def record_decision(self, *args: object, **kwargs: object) -> object:
        """首次模拟暂态故障，重试时写入真实 Semantica。"""
        if not self._failed:
            self._failed = True
            raise OSError("temporary semantica failure")
        return self._delegate.record_decision(*args, **kwargs)  # type: ignore[arg-type]


class AlwaysFailMarketDataPort:
    """证明 pending 恢复不依赖新行情采集成功。"""

    async def fetch_snapshot(self, instrument: str, as_of: datetime) -> MarketSnapshot:
        """返回已分类的公开行情暂态失败。"""
        del instrument, as_of
        raise MarketDataError(
            "temporary public market failure",
            category="OKX_REQUEST_ERROR",
            endpoint="/api/v5/market/ticker",
        )


@pytest.mark.asyncio
async def test_job_cancellation_is_propagated_and_releases_advisory_lock(
    session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """取消正在采集的 job 必须向上传播，并释放真实 PG session lock。"""
    as_of = datetime(2026, 8, 24, 15, 5, tzinfo=UTC)
    writer = TransactionalMarketObservationWriter(session_factory)
    blocking_port = BlockingMarketDataPort(_snapshot(as_of, price="100", oi="300"))
    evidence = SemanticaAdapter(
        tmp_path / "cancel-provenance.db",
        tmp_path / "cancel-agent-state",
    )
    job = ObservationJob(
        session_factory=session_factory,
        collector=MarketCollector(blocking_port, writer, clock=lambda: as_of),
        feature_engine=FeatureEngine(),
        rule_config=_rule_config(),
        investigation_service=SignalInvestigationService(
            session_factory,
            evidence,
            FakeInvestigationProvider(),
        ),
        notification_service=NotificationService(
            session_factory,
            None,
            web_base_url="https://whysignal.example",
        ),
    )

    running = asyncio.create_task(job.run(as_of))
    await asyncio.wait_for(blocking_port.started.wait(), timeout=2)
    running.cancel()
    with pytest.raises(asyncio.CancelledError):
        await running

    lock = PostgresAdvisoryLock(session_factory)
    assert await lock.acquire() is True
    await lock.release()


@pytest.mark.asyncio
async def test_scheduler_shutdown_waits_for_job_then_flushes_evidence() -> None:
    """关闭先拒绝新 job，等待在途任务结束，最后 flush Evidence Service。"""
    runner = BlockingJobRunner()
    evidence = RecordingEvidenceFlusher()
    scheduler = ObservationScheduler(
        runner,  # type: ignore[arg-type] - 测试只替换公开 run 边界
        evidence,  # type: ignore[arg-type] - 测试只替换公开 flush 边界
        clock=lambda: datetime(2026, 8, 24, 16, 0, tzinfo=UTC),
    )
    scheduler.start()
    running = asyncio.create_task(
        scheduler.run_once(datetime(2026, 8, 24, 16, 0, tzinfo=UTC))
    )
    await asyncio.wait_for(runner.started.wait(), timeout=2)

    stopping = asyncio.create_task(scheduler.shutdown())
    await asyncio.sleep(0)
    assert stopping.done() is False
    with pytest.raises(SchedulerStopped):
        await scheduler.run_once(datetime(2026, 8, 24, 16, 5, tzinfo=UTC))
    runner.release.set()
    await running
    await asyncio.wait_for(stopping, timeout=2)

    assert evidence.flush_calls == 1


@pytest.mark.asyncio
async def test_scheduler_flushes_evidence_even_when_active_job_fails() -> None:
    """在途 job 异常必须在 flush 后传播，不能跳过证据落盘。"""
    job = FailingBlockingJob()
    evidence = RecordingEvidenceFlusher()
    scheduler = ObservationScheduler(
        job,  # type: ignore[arg-type] - 测试公开 job 端口
        evidence,  # type: ignore[arg-type] - 测试公开 flush 端口
    )
    active = asyncio.create_task(
        scheduler.run_once(datetime(2026, 8, 24, 16, 10, tzinfo=UTC))
    )
    await job.started.wait()
    stopping = asyncio.create_task(scheduler.shutdown())
    job.release.set()

    with pytest.raises(RuntimeError, match="active job failed"):
        await stopping

    assert active.done()
    assert evidence.flush_calls == 1


class FailingBlockingJob:
    """等待 shutdown 开始后抛错的在途 job。"""

    def __init__(self) -> None:
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    async def run(self, as_of: datetime) -> object:
        """暴露运行状态后模拟业务异常。"""
        del as_of
        self.started.set()
        await self.release.wait()
        raise RuntimeError("active job failed")


class BlockingJobRunner:
    """让 scheduler 的在途 job 可观测且可控结束。"""

    def __init__(self) -> None:
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    async def run(self, as_of: datetime) -> object:
        """等待测试许可，模拟仍在执行的真实闭环。"""
        assert as_of.tzinfo is UTC
        self.started.set()
        await self.release.wait()
        return object()


class RecordingEvidenceFlusher:
    """记录 shutdown 的 Evidence flush 时序。"""

    def __init__(self) -> None:
        self.flush_calls = 0

    def flush(self) -> None:
        """记录一次同步持久化调用。"""
        self.flush_calls += 1
