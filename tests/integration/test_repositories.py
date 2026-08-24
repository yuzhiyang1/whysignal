import asyncio
import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import pytest
import pytest_asyncio
from sqlalchemy import func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from whysignal.persistence.models import (
    MarketObservationRecord,
    NotificationAttemptRecord,
    SignalRecord,
    UserFeedbackRecord,
)
from whysignal.persistence.repositories import (
    MarketObservationRepository,
    NotificationRepository,
    SignalRepository,
    UserFeedbackRepository,
)
from whysignal.signals.models import (
    NotificationChannel,
    SignalCandidate,
    SuccessfulNotification,
)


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
            numeric_value=100.0,
            unit="BTC",
        )
        await first_session.commit()

    async with session_factory() as second_session:
        duplicate = await MarketObservationRepository(second_session).get_or_create(
            source="OKX",
            instrument="BTC-USDT-SWAP",
            observed_at=observed_at,
            kind="OPEN_INTEREST",
            numeric_value=101.0,
            unit="BTC",
        )
        await second_session.commit()
        row_count = await second_session.scalar(
            select(func.count()).select_from(MarketObservationRecord)
        )

    assert duplicate.id == first.id
    assert row_count == 1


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
            select(func.count()).select_from(NotificationAttemptRecord).where(
                NotificationAttemptRecord.status == "FAILED"
            )
        )
        success_count = await session.scalar(
            select(func.count()).select_from(NotificationAttemptRecord).where(
                NotificationAttemptRecord.status == "SUCCEEDED"
            )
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
        row_count = await query_session.scalar(
            select(func.count()).select_from(SignalRecord)
        )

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
            select(func.count()).select_from(NotificationAttemptRecord).where(
                NotificationAttemptRecord.status == "SUCCEEDED"
            )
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
