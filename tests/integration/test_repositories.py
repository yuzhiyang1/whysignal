import asyncio
import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
import pytest_asyncio
from sqlalchemy import func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from whysignal.market.collector import MarketCollectionFailed, MarketCollector
from whysignal.market.models import MarketSnapshot
from whysignal.persistence.models import (
    MarketObservationRecord,
    NotificationAttemptRecord,
    SignalRecord,
    UserFeedbackRecord,
)
from whysignal.persistence.repositories import (
    AttemptLease,
    InvestigationAttemptRepository,
    LeaseLost,
    MarketObservationIdempotencyConflict,
    MarketObservationRepository,
    NotificationIdempotencyConflict,
    NotificationRepository,
    SignalRepository,
    UserFeedbackRepository,
)
from whysignal.signals.models import (
    InvestigationPhase,
    NotificationChannel,
    SignalCandidate,
    SuccessfulNotification,
)
from whysignal.signals.service import SignalInvestigationService
from whysignal.worker.jobs import TransactionalMarketObservationWriter


@pytest_asyncio.fixture
async def session_factory() -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    """连接显式测试库，并在用例后清理 WhySignal 自有表。"""
    database_url = os.getenv("WHYSIGNAL_TEST_DATABASE_URL")
    if database_url is None:
        pytest.skip("需要 WHYSIGNAL_TEST_DATABASE_URL 才能运行 PostgreSQL 集成测试")

    database_name = make_url(database_url).database or ""
    if not database_name.startswith("whysignal_test"):
        pytest.fail("集成测试只允许连接 whysignal_test 前缀的专用数据库")

    engine = create_async_engine(database_url)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        yield factory
    finally:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "TRUNCATE TABLE notification_attempts, evidence_refs, "
                    "user_feedback, signal_outcomes, signals, derived_features, "
                    "market_observations RESTART IDENTITY CASCADE"
                )
            )
        await engine.dispose()


@pytest.mark.asyncio
async def test_signal_repository_returns_existing_signal_for_same_rule_window(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """同一标的、规则版本和窗口只能产生一个候选信号。"""
    window_start = datetime(2026, 8, 24, 0, 0, tzinfo=UTC)
    candidate = SignalCandidate(
        instrument="BTC-USDT-SWAP",
        rule_version="oi-funding-v1",
        window_start=window_start,
        window_end=window_start + timedelta(minutes=5),
        summary="OI 与 funding 同时异常",
        score=0.82,
        snapshot={"oi_change_pct": 8.1, "funding_rate": 0.0003},
    )

    async with session_factory() as first_session:
        first = await SignalRepository(first_session).get_or_create(candidate)
        await first_session.commit()

    async with session_factory() as second_session:
        duplicate = await SignalRepository(second_session).get_or_create(
            SignalCandidate(
                instrument="BTC-USDT-SWAP",
                rule_version="oi-funding-v1",
                window_start=window_start,
                window_end=window_start + timedelta(minutes=5),
                summary="重复运行时的新摘要不得生成第二行",
                score=0.91,
            )
        )
        await second_session.commit()

    assert duplicate.id == first.id


@pytest.mark.parametrize("takeover_owner", ["worker-b", "worker-a"])
@pytest.mark.asyncio
async def test_investigation_fencing_rejects_old_epoch_updates_and_release(
    session_factory: async_sessionmaker[AsyncSession],
    takeover_owner: str,
) -> None:
    """无论 owner 是否复用，旧 epoch 都不能推进 phase 或清除新租约。"""
    now = datetime.now(UTC)
    async with session_factory() as session:
        signal = await SignalRepository(session).get_or_create(
            _candidate_at(datetime(2026, 8, 24, 0, 30, tzinfo=UTC))
        )
        repository = InvestigationAttemptRepository(session)
        attempt = await repository.get_or_create(
            signal_id=signal.id,
            attempt_key=signal.idempotency_key,
            request_snapshot={"candidate_key": signal.idempotency_key},
            evidence_plan={"version": 1, "entries": []},
            lease_owner="worker-a",
            lease_expires_at=now - timedelta(seconds=1),
        )
        await session.commit()
        old_lease = AttemptLease(
            attempt_id=attempt.id,
            signal_id=signal.id,
            owner="worker-a",
            epoch=attempt.lease_epoch,
        )

    async with session_factory() as session:
        repository = InvestigationAttemptRepository(session)
        new_lease = await repository.claim(
            signal_id=signal.id,
            owner=takeover_owner,
            now=now,
            lease_expires_at=now + timedelta(seconds=30),
        )
        assert new_lease is not None and new_lease.epoch > old_lease.epoch

        with pytest.raises(LeaseLost):
            await repository.renew_fenced(
                old_lease,
                expected_phase=InvestigationPhase.PREPARED,
                lease_expires_at=now + timedelta(seconds=60),
            )
        with pytest.raises(LeaseLost):
            await repository.advance_fenced(
                old_lease,
                expected_phase=InvestigationPhase.PREPARED,
                target=InvestigationPhase.CONTEXT_READY,
            )
        with pytest.raises(LeaseLost):
            await repository.release_fenced(
                old_lease,
                expected_phase=InvestigationPhase.PREPARED,
                error_type="OLD_WORKER_FAILURE",
            )
        current = await repository.lock_for_update(signal.id)

    assert current.phase == InvestigationPhase.PREPARED
    assert current.lease_owner == takeover_owner
    assert current.lease_epoch == new_lease.epoch


@pytest.mark.parametrize(
    "expected_phase",
    [
        InvestigationPhase.PREPARED,
        InvestigationPhase.EVIDENCE_READY,
        InvestigationPhase.MODEL_COMPLETED,
    ],
)
@pytest.mark.asyncio
async def test_real_pg_preflight_rejects_stale_lease_before_external_call(
    session_factory: async_sessionmaker[AsyncSession],
    expected_phase: InvestigationPhase,
) -> None:
    """真实 PG fencing 失败时，共用 wrapper 不能调用任一外部端口。"""
    now = datetime.now(UTC)
    async with session_factory() as session:
        signal = await SignalRepository(session).get_or_create(
            _candidate_at(datetime(2026, 8, 24, 0, 35, tzinfo=UTC))
        )
        repository = InvestigationAttemptRepository(session)
        attempt = await repository.get_or_create(
            signal_id=signal.id,
            attempt_key=signal.idempotency_key,
            request_snapshot={"candidate_key": signal.idempotency_key},
            evidence_plan={"version": 1, "entries": []},
            lease_owner="stale-worker",
            lease_expires_at=now - timedelta(seconds=1),
        )
        await session.commit()
        stale_lease = AttemptLease(
            attempt_id=attempt.id,
            signal_id=signal.id,
            owner="stale-worker",
            epoch=attempt.lease_epoch,
        )

    async with session_factory() as session:
        claimed = await InvestigationAttemptRepository(session).claim(
            signal_id=signal.id,
            owner="new-worker",
            now=now,
            lease_expires_at=now + timedelta(seconds=30),
        )
        assert claimed is not None
        await session.commit()

    service = object.__new__(SignalInvestigationService)
    service._session_factory = session_factory  # noqa: SLF001 - 真实 wrapper 集成边界
    service._lease_seconds = 1  # noqa: SLF001
    service._heartbeat_enabled = True  # noqa: SLF001
    calls = 0

    async def external_operation() -> None:
        """记录 stale lease 是否触发外部端口。"""
        nonlocal calls
        calls += 1

    with pytest.raises(LeaseLost):
        await service._run_external(  # noqa: SLF001 - 验证共用外部边界
            stale_lease,
            expected_phase,
            external_operation,
            timeout_seconds=1,
        )

    assert calls == 0


@pytest.mark.asyncio
async def test_notification_repository_returns_existing_success_for_same_channel(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """同一信号和渠道只能保存一次成功通知。"""
    window_start = datetime(2026, 8, 24, 1, 0, tzinfo=UTC)
    candidate = SignalCandidate(
        instrument="BTC-USDT-SWAP",
        rule_version="oi-funding-v1",
        window_start=window_start,
        window_end=window_start + timedelta(minutes=5),
        summary="OI 与 funding 同时异常",
        score=0.82,
    )

    async with session_factory() as session:
        signal = await SignalRepository(session).get_or_create(candidate)
        await session.commit()

    delivered_at = datetime(2026, 8, 24, 1, 6, tzinfo=UTC)
    notification = SuccessfulNotification(
        signal_id=signal.id,
        channel=NotificationChannel.FEISHU,
        delivered_at=delivered_at,
        provider_message_id="om_123",
    )
    async with session_factory() as first_session:
        first = await NotificationRepository(first_session).record_success(notification)
        await first_session.commit()

    async with session_factory() as second_session:
        duplicate = await NotificationRepository(second_session).record_success(
            SuccessfulNotification(
                signal_id=signal.id,
                channel=NotificationChannel.FEISHU,
                delivered_at=delivered_at + timedelta(seconds=3),
                provider_message_id="om_duplicate_callback",
            )
        )
        await second_session.commit()

    assert duplicate.id == first.id


@pytest.mark.asyncio
async def test_market_observation_repository_deduplicates_source_window(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """同一来源、标的、观察时间和类型只能保存一条行情。"""
    observed_at = datetime(2026, 8, 24, 2, 0, tzinfo=UTC)

    async with session_factory() as first_session:
        first = await MarketObservationRepository(first_session).get_or_create(
            source="OKX",
            instrument="BTC-USDT-SWAP",
            observed_at=observed_at,
            kind="OPEN_INTEREST",
            numeric_value=Decimal("100.000000000000000001"),
            unit="BTC",
        )
        await first_session.commit()

    async with session_factory() as second_session:
        duplicate = await MarketObservationRepository(second_session).get_or_create(
            source="OKX",
            instrument="BTC-USDT-SWAP",
            observed_at=observed_at,
            kind="OPEN_INTEREST",
            numeric_value=Decimal("100.000000000000000001"),
            unit="BTC",
        )
        await second_session.commit()
        row_count = await second_session.scalar(
            select(func.count()).select_from(MarketObservationRecord)
        )

    assert duplicate.id == first.id
    assert duplicate.numeric_value == Decimal("100.000000000000000001")
    assert isinstance(duplicate.numeric_value, Decimal)
    assert row_count == 1


@pytest.mark.parametrize(
    "changed_fields",
    [
        {"numeric_value": Decimal("101")},
        {"observed_at": datetime(2026, 8, 24, 2, 0, 1, tzinfo=UTC)},
        {"unit": "USD"},
        {"snapshot": {"raw": "changed"}},
    ],
)
@pytest.mark.asyncio
async def test_market_observation_repository_rejects_same_slot_with_changed_content(
    session_factory: async_sessionmaker[AsyncSession],
    changed_fields: dict[str, object],
) -> None:
    """同一槽位键只能重放完全相同的不可变 observation 内容。"""
    slot_at = datetime(2026, 8, 24, 2, 5, tzinfo=UTC)
    base: dict[str, object] = {
        "source": "OKX",
        "instrument": "BTC-USDT-SWAP",
        "observed_at": slot_at,
        "collection_slot_at": slot_at,
        "kind": "OPEN_INTEREST",
        "numeric_value": Decimal("100"),
        "unit": "BTC",
        "snapshot": {"raw": "original"},
    }
    async with session_factory() as session:
        repository = MarketObservationRepository(session)
        await repository.get_or_create(**base)  # type: ignore[arg-type]
        await session.commit()

    async with session_factory() as session:
        repository = MarketObservationRepository(session)
        retry = {**base, **changed_fields}
        with pytest.raises(MarketObservationIdempotencyConflict):
            await repository.get_or_create(**retry)  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_market_observation_repository_keeps_distinct_gap_categories_and_endpoints(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """同一周期的不同缺口语义必须分开审计，完全相同的失败重试才去重。"""
    observed_at = datetime(2026, 8, 24, 2, 1, tzinfo=UTC)

    async with session_factory() as session:
        repository = MarketObservationRepository(session)
        missing_ticker = await repository.get_or_create(
            source="OKX",
            instrument="BTC-USDT-SWAP",
            observed_at=observed_at,
            kind="COLLECTION_GAP",
            snapshot={"category": "OKX_EMPTY_DATA", "endpoint": "/api/v5/market/ticker"},
        )
        malformed_ticker = await repository.get_or_create(
            source="OKX",
            instrument="BTC-USDT-SWAP",
            observed_at=observed_at,
            kind="COLLECTION_GAP",
            snapshot={"category": "OKX_INVALID_JSON", "endpoint": "/api/v5/market/ticker"},
        )
        missing_funding = await repository.get_or_create(
            source="OKX",
            instrument="BTC-USDT-SWAP",
            observed_at=observed_at,
            kind="COLLECTION_GAP",
            snapshot={"category": "OKX_EMPTY_DATA", "endpoint": "/api/v5/public/funding-rate"},
        )
        duplicate_missing_ticker = await repository.get_or_create(
            source="OKX",
            instrument="BTC-USDT-SWAP",
            observed_at=observed_at,
            kind="COLLECTION_GAP",
            snapshot={
                "category": "OKX_EMPTY_DATA",
                "endpoint": "/api/v5/market/ticker",
            },
        )
        await session.commit()
        row_count = await session.scalar(select(func.count()).select_from(MarketObservationRecord))

    assert missing_ticker.id != malformed_ticker.id
    assert missing_ticker.id != missing_funding.id
    assert duplicate_missing_ticker.id == missing_ticker.id
    assert row_count == 3


@pytest.mark.parametrize(
    ("snapshot", "collector_kwargs", "expected_category"),
    [
        (
            MarketSnapshot(
                instrument="BTC-USDT-SWAP",
                price=Decimal("100"),
                volume_24h=Decimal("200"),
                open_interest=Decimal("300"),
                funding_rate=Decimal("0.0001"),
                price_observed_at=datetime(2026, 8, 24, 2, 9, tzinfo=UTC),
                open_interest_observed_at=datetime(2026, 8, 24, 2, 9, tzinfo=UTC),
                funding_observed_at=datetime(2026, 8, 24, 2, 9, tzinfo=UTC),
            ),
            {"max_staleness_seconds": 30},
            "STALE_DATA",
        ),
        (
            MarketSnapshot(
                instrument="BTC-USDT-SWAP",
                price=Decimal("100"),
                volume_24h=Decimal("200"),
                open_interest=Decimal("300"),
                funding_rate=None,
                price_observed_at=datetime(2026, 8, 24, 2, 10, tzinfo=UTC),
                open_interest_observed_at=datetime(2026, 8, 24, 2, 10, tzinfo=UTC),
                funding_observed_at=datetime(2026, 8, 24, 2, 10, tzinfo=UTC),
            ),
            {},
            "MISSING_FIELDS",
        ),
    ],
)
@pytest.mark.asyncio
async def test_collector_persists_endpoint_not_applicable_gap_without_masking_failure(
    session_factory: async_sessionmaker[AsyncSession],
    snapshot: MarketSnapshot,
    collector_kwargs: dict[str, float],
    expected_category: str,
) -> None:
    """无端点的本地完整性失败必须写 gap，且对调用方保持原分类异常。"""
    cycle_started_at = datetime(2026, 8, 24, 2, 10, tzinfo=UTC)
    collector = MarketCollector(
        StaticMarketDataPort(snapshot),
        TransactionalMarketObservationWriter(session_factory),
        clock=lambda: cycle_started_at,
        **collector_kwargs,
    )
    with pytest.raises(MarketCollectionFailed) as raised:
        await collector.collect(cycle_started_at)
    async with session_factory() as session:
        gaps = list(
            await session.scalars(
                select(MarketObservationRecord).where(
                    MarketObservationRecord.kind == "COLLECTION_GAP"
                )
            )
        )

    assert raised.value.category == expected_category
    assert len(gaps) == 1
    assert gaps[0].snapshot["category"] == expected_category
    assert gaps[0].snapshot["endpoint"] == "NOT_APPLICABLE"


@pytest.mark.asyncio
async def test_repository_normalizes_missing_gap_endpoint_without_merging_categories(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """无 endpoint 的本地 gap 使用不适用语义；重试去重且不同 category 分流。"""
    observed_at = datetime(2026, 8, 24, 2, 11, tzinfo=UTC)
    async with session_factory() as session:
        repository = MarketObservationRepository(session)
        first = await repository.get_or_create(
            source="OKX",
            instrument="BTC-USDT-SWAP",
            observed_at=observed_at,
            kind="COLLECTION_GAP",
            snapshot={"category": "STALE_DATA", "age_seconds": 61.0},
        )
        retry = await repository.get_or_create(
            source="OKX",
            instrument="BTC-USDT-SWAP",
            observed_at=observed_at,
            kind="COLLECTION_GAP",
            snapshot={"category": "STALE_DATA", "age_seconds": 61.0},
        )
        none_endpoint_retry = await repository.get_or_create(
            source="OKX",
            instrument="BTC-USDT-SWAP",
            observed_at=observed_at,
            kind="COLLECTION_GAP",
            snapshot={"category": "STALE_DATA", "age_seconds": 61.0, "endpoint": None},
        )
        blank_endpoint_retry = await repository.get_or_create(
            source="OKX",
            instrument="BTC-USDT-SWAP",
            observed_at=observed_at,
            kind="COLLECTION_GAP",
            snapshot={
                "category": "STALE_DATA",
                "age_seconds": 61.0,
                "endpoint": " \t",
            },
        )
        different_category = await repository.get_or_create(
            source="OKX",
            instrument="BTC-USDT-SWAP",
            observed_at=observed_at,
            kind="COLLECTION_GAP",
            snapshot={"category": "MISSING_FIELDS", "missing_fields": ["funding_rate"]},
        )
        with pytest.raises(ValueError, match="category"):
            await repository.get_or_create(
                source="OKX",
                instrument="BTC-USDT-SWAP",
                observed_at=observed_at,
                kind="COLLECTION_GAP",
                snapshot={"endpoint": "NOT_APPLICABLE"},
            )
        await session.commit()

    assert first.id == retry.id
    assert none_endpoint_retry.id == first.id
    assert blank_endpoint_retry.id == first.id
    assert first.snapshot["endpoint"] == "NOT_APPLICABLE"
    assert different_category.id != first.id
    assert different_category.snapshot["endpoint"] == "NOT_APPLICABLE"


@pytest.mark.parametrize("invalid_endpoint", [123, ["/api/v5/market/ticker"]])
@pytest.mark.asyncio
async def test_repository_rejects_non_string_gap_endpoint(
    session_factory: async_sessionmaker[AsyncSession],
    invalid_endpoint: object,
) -> None:
    """整数和列表 endpoint 都是契约错误，不能静默改写成不适用。"""
    async with session_factory() as session:
        with pytest.raises(ValueError, match="endpoint.*字符串"):
            await MarketObservationRepository(session).get_or_create(
                source="OKX",
                instrument="BTC-USDT-SWAP",
                observed_at=datetime(2026, 8, 24, 2, 12, tzinfo=UTC),
                kind="COLLECTION_GAP",
                snapshot={"category": "OKX_INVALID_ENDPOINT", "endpoint": invalid_endpoint},
            )

        row_count = await session.scalar(select(func.count()).select_from(MarketObservationRecord))

    assert row_count == 0


class StaticMarketDataPort:
    """为 collector 与真实仓储组合测试提供固定快照。"""

    def __init__(self, snapshot: MarketSnapshot) -> None:
        self._snapshot = snapshot

    async def fetch_snapshot(self, instrument: str, as_of: datetime) -> MarketSnapshot:
        """断言唯一标的和 UTC 周期后返回固定本地失败快照。"""
        assert instrument == "BTC-USDT-SWAP"
        assert as_of.tzinfo is UTC
        return self._snapshot


@pytest.mark.asyncio
async def test_user_feedback_repository_deduplicates_signal_feedback_type(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """同一信号的同类反馈只能保存一次。"""
    candidate = _candidate_at(datetime(2026, 8, 24, 3, 0, tzinfo=UTC))
    async with session_factory() as signal_session:
        signal = await SignalRepository(signal_session).get_or_create(candidate)
        await signal_session.commit()

    async with session_factory() as first_session:
        first = await UserFeedbackRepository(first_session).get_or_create(
            signal_id=signal.id,
            feedback_type="VALUABLE",
            comment="解释清晰",
        )
        await first_session.commit()

    async with session_factory() as second_session:
        duplicate = await UserFeedbackRepository(second_session).get_or_create(
            signal_id=signal.id,
            feedback_type="VALUABLE",
            comment="重复回调不覆盖原反馈",
        )
        await second_session.commit()
        row_count = await second_session.scalar(
            select(func.count()).select_from(UserFeedbackRecord)
        )

    assert duplicate.id == first.id
    assert duplicate.comment == "解释清晰"
    assert row_count == 1


def _candidate_at(window_start: datetime) -> SignalCandidate:
    """为仓储行为用例生成互不冲突的候选信号。"""
    return SignalCandidate(
        instrument="BTC-USDT-SWAP",
        rule_version="oi-funding-v1",
        window_start=window_start,
        window_end=window_start + timedelta(minutes=5),
        summary="OI 与 funding 同时异常",
        score=0.82,
    )


@pytest.mark.asyncio
async def test_notification_repository_allows_failures_but_deduplicates_success(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """失败尝试可追溯多次，但每个信号渠道只能成功一次。"""
    async with session_factory() as signal_session:
        signal = await SignalRepository(signal_session).get_or_create(
            _candidate_at(datetime(2026, 8, 24, 4, 0, tzinfo=UTC))
        )
        await signal_session.commit()

    async with session_factory() as session:
        repository = NotificationRepository(session)
        first_failure = await repository.record_failure(
            signal_id=signal.id,
            channel=NotificationChannel.FEISHU,
            idempotency_key="failure-attempt-1",
            error_message="timeout",
        )
        second_failure = await repository.record_failure(
            signal_id=signal.id,
            channel=NotificationChannel.FEISHU,
            idempotency_key="failure-attempt-2",
            error_message="rate limited",
        )
        first_success = await repository.record_success(
            SuccessfulNotification(
                signal_id=signal.id,
                channel=NotificationChannel.FEISHU,
                delivered_at=datetime(2026, 8, 24, 4, 6, tzinfo=UTC),
                provider_message_id="om_success_1",
            )
        )
        duplicate_success = await repository.record_success(
            SuccessfulNotification(
                signal_id=signal.id,
                channel=NotificationChannel.FEISHU,
                delivered_at=datetime(2026, 8, 24, 4, 7, tzinfo=UTC),
                provider_message_id="om_success_2",
            )
        )
        await session.commit()
        failed_count = await session.scalar(
            select(func.count())
            .select_from(NotificationAttemptRecord)
            .where(NotificationAttemptRecord.status == "FAILED")
        )
        success_count = await session.scalar(
            select(func.count())
            .select_from(NotificationAttemptRecord)
            .where(NotificationAttemptRecord.status == "SUCCEEDED")
        )

    assert first_failure.id != second_failure.id
    assert duplicate_success.id == first_success.id
    assert failed_count == 2
    assert success_count == 1


@pytest.mark.asyncio
async def test_concurrent_signal_creation_returns_one_database_record(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """两个独立事务并发命中相同规则窗口时应收敛到同一信号。"""
    candidate = _candidate_at(datetime(2026, 8, 24, 5, 0, tzinfo=UTC))

    async def create_in_independent_transaction() -> object:
        async with session_factory() as session:
            signal = await SignalRepository(session).get_or_create(candidate)
            await session.commit()
            return signal.id

    first_id, second_id = await asyncio.gather(
        create_in_independent_transaction(),
        create_in_independent_transaction(),
    )

    async with session_factory() as query_session:
        row_count = await query_session.scalar(select(func.count()).select_from(SignalRecord))

    assert first_id == second_id
    assert row_count == 1


@pytest.mark.asyncio
async def test_concurrent_success_notification_returns_one_database_record(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """两个独立事务并发成功回调时应收敛到同一渠道记录。"""
    async with session_factory() as signal_session:
        signal = await SignalRepository(signal_session).get_or_create(
            _candidate_at(datetime(2026, 8, 24, 6, 0, tzinfo=UTC))
        )
        await signal_session.commit()

    async def notify_in_independent_transaction(sequence: int) -> object:
        async with session_factory() as session:
            notification = await NotificationRepository(session).record_success(
                SuccessfulNotification(
                    signal_id=signal.id,
                    channel=NotificationChannel.FEISHU,
                    delivered_at=datetime(2026, 8, 24, 6, 6, sequence, tzinfo=UTC),
                    provider_message_id=f"om_concurrent_{sequence}",
                )
            )
            await session.commit()
            return notification.id

    first_id, second_id = await asyncio.gather(
        notify_in_independent_transaction(1),
        notify_in_independent_transaction(2),
    )

    async with session_factory() as query_session:
        row_count = await query_session.scalar(
            select(func.count())
            .select_from(NotificationAttemptRecord)
            .where(NotificationAttemptRecord.status == "SUCCEEDED")
        )

    assert first_id == second_id
    assert row_count == 1


@pytest.mark.asyncio
async def test_session_remains_usable_after_idempotency_conflict(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """冲突路径后 session 仍应支持提交、回滚和后续查询。"""
    candidate = _candidate_at(datetime(2026, 8, 24, 7, 0, tzinfo=UTC))
    async with session_factory() as seed_session:
        original = await SignalRepository(seed_session).get_or_create(candidate)
        await seed_session.commit()

    async with session_factory() as conflict_session:
        duplicate = await SignalRepository(conflict_session).get_or_create(candidate)
        await conflict_session.commit()
        count_after_commit = await conflict_session.scalar(
            select(func.count()).select_from(SignalRecord)
        )
        await conflict_session.rollback()
        loaded_after_rollback = await conflict_session.get(SignalRecord, original.id)

    assert duplicate.id == original.id
    assert count_after_commit == 1
    assert loaded_after_rollback is not None


@pytest.mark.asyncio
async def test_partial_unique_index_rejects_distinct_success_keys_only(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """部分唯一索引必须独立于全局幂等键约束成功通知。"""
    async with session_factory() as signal_session:
        signal = await SignalRepository(signal_session).get_or_create(
            _candidate_at(datetime(2026, 8, 24, 8, 0, tzinfo=UTC))
        )
        await signal_session.commit()

    async with session_factory() as seed_session:
        seed_session.add_all(
            [
                NotificationAttemptRecord(
                    signal_id=signal.id,
                    channel="FEISHU",
                    status="FAILED",
                    idempotency_key="raw-failed-key-1",
                    error_message="timeout",
                    response_snapshot={},
                ),
                NotificationAttemptRecord(
                    signal_id=signal.id,
                    channel="FEISHU",
                    status="FAILED",
                    idempotency_key="raw-failed-key-2",
                    error_message="rate limited",
                    response_snapshot={},
                ),
                NotificationAttemptRecord(
                    signal_id=signal.id,
                    channel="FEISHU",
                    status="SUCCEEDED",
                    idempotency_key="raw-success-key-1",
                    provider_message_id="om_raw_1",
                    response_snapshot={},
                ),
            ]
        )
        await seed_session.commit()

    async with session_factory() as conflict_session:
        conflict_session.add(
            NotificationAttemptRecord(
                signal_id=signal.id,
                channel="FEISHU",
                status="SUCCEEDED",
                idempotency_key="raw-success-key-2",
                provider_message_id="om_raw_2",
                response_snapshot={},
            )
        )
        with pytest.raises(IntegrityError, match="uq_notification_success_per_channel"):
            await conflict_session.commit()
        await conflict_session.rollback()

    async with session_factory() as query_session:
        failed_count = await query_session.scalar(
            select(func.count())
            .select_from(NotificationAttemptRecord)
            .where(NotificationAttemptRecord.status == "FAILED")
        )
        success_count = await query_session.scalar(
            select(func.count())
            .select_from(NotificationAttemptRecord)
            .where(NotificationAttemptRecord.status == "SUCCEEDED")
        )

    assert failed_count == 2
    assert success_count == 1


@pytest.mark.asyncio
async def test_failure_key_cannot_be_reused_for_another_signal(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """失败通知幂等键不能跨信号静默返回旧记录。"""
    async with session_factory() as signal_session:
        first_signal = await SignalRepository(signal_session).get_or_create(
            _candidate_at(datetime(2026, 8, 24, 9, 0, tzinfo=UTC))
        )
        second_signal = await SignalRepository(signal_session).get_or_create(
            _candidate_at(datetime(2026, 8, 24, 9, 5, tzinfo=UTC))
        )
        await signal_session.commit()

    async with session_factory() as session:
        repository = NotificationRepository(session)
        await repository.record_failure(
            signal_id=first_signal.id,
            channel=NotificationChannel.FEISHU,
            idempotency_key="reused-across-signals",
            error_message="timeout",
            response_snapshot={"code": 504},
        )

        with pytest.raises(NotificationIdempotencyConflict, match="signal_id"):
            await repository.record_failure(
                signal_id=second_signal.id,
                channel=NotificationChannel.FEISHU,
                idempotency_key="reused-across-signals",
                error_message="timeout",
                response_snapshot={"code": 504},
            )


@pytest.mark.asyncio
async def test_failure_key_cannot_be_reused_for_another_channel(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """失败通知幂等键不能跨渠道静默返回旧记录。"""
    async with session_factory() as signal_session:
        signal = await SignalRepository(signal_session).get_or_create(
            _candidate_at(datetime(2026, 8, 24, 10, 0, tzinfo=UTC))
        )
        await signal_session.commit()

    async with session_factory() as session:
        repository = NotificationRepository(session)
        await repository.record_failure(
            signal_id=signal.id,
            channel=NotificationChannel.FEISHU,
            idempotency_key="reused-across-channels",
            error_message="timeout",
            response_snapshot={"code": 504},
        )

        with pytest.raises(NotificationIdempotencyConflict, match="channel"):
            await repository.record_failure(
                signal_id=signal.id,
                channel=NotificationChannel.WEB,
                idempotency_key="reused-across-channels",
                error_message="timeout",
                response_snapshot={"code": 504},
            )


@pytest.mark.asyncio
async def test_failure_key_cannot_be_reused_across_status(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """成功通知占用的幂等键不能被失败通知复用。"""
    async with session_factory() as signal_session:
        signal = await SignalRepository(signal_session).get_or_create(
            _candidate_at(datetime(2026, 8, 24, 11, 0, tzinfo=UTC))
        )
        signal_session.add(
            NotificationAttemptRecord(
                signal_id=signal.id,
                channel="FEISHU",
                status="SUCCEEDED",
                idempotency_key="reused-across-status",
                provider_message_id="om_existing",
                response_snapshot={"code": 0},
            )
        )
        await signal_session.commit()

    async with session_factory() as session:
        with pytest.raises(NotificationIdempotencyConflict, match="status"):
            await NotificationRepository(session).record_failure(
                signal_id=signal.id,
                channel=NotificationChannel.FEISHU,
                idempotency_key="reused-across-status",
                error_message="timeout",
                response_snapshot={"code": 504},
            )


@pytest.mark.parametrize(
    ("retry_error", "retry_snapshot", "mismatched_field"),
    [
        ("rate limited", {"code": 504}, "error_message"),
        ("timeout", {"code": 429}, "response_snapshot"),
    ],
)
@pytest.mark.asyncio
async def test_failure_key_rejects_payload_mismatch(
    session_factory: async_sessionmaker[AsyncSession],
    retry_error: str,
    retry_snapshot: dict[str, int],
    mismatched_field: str,
) -> None:
    """同一失败幂等键不能代表不同错误载荷。"""
    async with session_factory() as signal_session:
        signal = await SignalRepository(signal_session).get_or_create(
            _candidate_at(datetime(2026, 8, 24, 12, 0, tzinfo=UTC))
        )
        await signal_session.commit()

    idempotency_key = f"reused-with-{mismatched_field}"
    async with session_factory() as session:
        repository = NotificationRepository(session)
        await repository.record_failure(
            signal_id=signal.id,
            channel=NotificationChannel.FEISHU,
            idempotency_key=idempotency_key,
            error_message="timeout",
            response_snapshot={"code": 504},
        )

        with pytest.raises(NotificationIdempotencyConflict, match=mismatched_field):
            await repository.record_failure(
                signal_id=signal.id,
                channel=NotificationChannel.FEISHU,
                idempotency_key=idempotency_key,
                error_message=retry_error,
                response_snapshot=retry_snapshot,
            )


@pytest.mark.asyncio
async def test_failure_key_returns_existing_record_for_same_payload(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """同一失败语义的合法重试应返回原记录。"""
    async with session_factory() as signal_session:
        signal = await SignalRepository(signal_session).get_or_create(
            _candidate_at(datetime(2026, 8, 24, 13, 0, tzinfo=UTC))
        )
        await signal_session.commit()

    retry_payload = {
        "signal_id": signal.id,
        "channel": NotificationChannel.FEISHU,
        "idempotency_key": "same-failure-payload",
        "error_message": "timeout",
        "response_snapshot": {"code": 504},
    }
    async with session_factory() as first_session:
        first = await NotificationRepository(first_session).record_failure(**retry_payload)
        await first_session.commit()

    async with session_factory() as second_session:
        duplicate = await NotificationRepository(second_session).record_failure(**retry_payload)
        await second_session.commit()
        row_count = await second_session.scalar(
            select(func.count()).select_from(NotificationAttemptRecord)
        )

    assert duplicate.id == first.id
    assert row_count == 1
