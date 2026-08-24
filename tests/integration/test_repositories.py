import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from whysignal.persistence.repositories import NotificationRepository, SignalRepository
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
