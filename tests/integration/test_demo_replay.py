import json
import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from sqlalchemy import func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from whysignal.persistence.models import (
    DerivedFeatureRecord,
    MarketObservationRecord,
    SignalOutcomeRecord,
    SignalRecord,
)
from whysignal.replay.models import ReplayRequest
from whysignal.replay.service import run_replay

_DEMO_PATH = Path("data/demo/btc_short_crowding.json")
_CANDIDATE_AS_OF = datetime(2026, 8, 1, 0, 30, tzinfo=UTC)
_EVALUATION_AS_OF = datetime(2026, 8, 1, 0, 55, tzinfo=UTC)


@pytest_asyncio.fixture
async def replay_database() -> AsyncIterator[
    tuple[str, async_sessionmaker[AsyncSession]]
]:
    """复用项目约定的真实 PostgreSQL 测试库，并显式隔离两次运行。"""
    database_url = os.getenv("WHYSIGNAL_TEST_DATABASE_URL")
    if database_url is None:
        pytest.skip("需要 WHYSIGNAL_TEST_DATABASE_URL 才能运行演示回放")
    url = make_url(database_url)
    if url.port != 55432 or not (url.database or "").startswith("whysignal_test"):
        pytest.fail("演示回放只允许连接 55432 的 whysignal_test 隔离库")

    engine = create_async_engine(database_url)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    await _truncate(factory)
    try:
        yield database_url, factory
    finally:
        await _truncate(factory)
        await engine.dispose()


@pytest.mark.asyncio
async def test_synthetic_demo_replay_is_byte_identical_across_isolated_runs(
    replay_database: tuple[str, async_sessionmaker[AsyncSession]],
    tmp_path: Path,
) -> None:
    """相同合成输入在两个隔离状态中产生逐字节相同的完整报告。"""
    database_url, session_factory = replay_database
    first = await _run(database_url, tmp_path / "run-1")
    assert first.candidate_count == 1
    assert first.candidate_attempt_count == 1
    assert first.unique_accepted_candidate_count == 1
    assert first.notification_count == 1
    assert first.notification_count_definition == "NOTIFIED_DECISION_COUNT"
    assert first.suppressed_count == 0
    assert first.duplicate_count == 0
    assert first.citation_correctness_pct == 100
    assert first.average_latency_seconds == Decimal("2.0000")
    assert first.fake_provider_call_count == 1
    assert first.evaluated_outcome_count == 1
    assert first.data_classification == "SYNTHETIC_DEMO"
    assert "不是真实 BTC 历史" in first.disclaimer
    assert not any(
        "accuracy" in key.casefold()
        for key in _all_keys(first.model_dump(mode="json"))
    )
    assert "首次命中外再次出现相同" in first.duplicate_definition
    assert first.outcomes[0].direction == "DOWN"
    assert first.outcomes[0].realized_return_pct == Decimal("-1.4925")
    assert first.outcomes[0].max_abs_move_pct == Decimal("1.4925")
    serialized_outcome = json.loads(first.model_dump_json())["outcomes"][0]
    assert serialized_outcome["realized_return_pct"] == "-1.4925"
    assert serialized_outcome["max_abs_move_pct"] == "1.4925"
    await _assert_persisted_demo_shape(session_factory)

    first_bytes = first.model_dump_json().encode("utf-8")
    await _truncate(session_factory)
    second = await _run(database_url, tmp_path / "run-2")

    assert second.model_dump_json().encode("utf-8") == first_bytes


def _all_keys(value: Any) -> tuple[str, ...]:
    """递归枚举报告键，防止任何层级暗示预测准确率。"""
    if isinstance(value, dict):
        return tuple(
            key
            for name, item in value.items()
            for key in (str(name), *_all_keys(item))
        )
    if isinstance(value, list | tuple):
        return tuple(key for item in value for key in _all_keys(item))
    return ()


async def _run(database_url: str, state_root: Path):
    """为单次回放绑定独立 Semantica 文件。"""
    return await run_replay(
        ReplayRequest(
            dataset_path=_DEMO_PATH,
            database_url=database_url,
            candidate_as_of=_CANDIDATE_AS_OF,
            evaluation_as_of=_EVALUATION_AS_OF,
            semantica_provenance_path=state_root / "provenance.db",
            semantica_state_path=state_root / "agent-state",
        )
    )


async def _assert_persisted_demo_shape(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """确认第七窗口只生成一个候选，后五个快照仅增加结果事实。"""
    async with session_factory() as session:
        observations = await session.scalar(
            select(func.count()).select_from(MarketObservationRecord)
        )
        features = await session.scalar(select(func.count()).select_from(DerivedFeatureRecord))
        signals = await session.scalar(select(func.count()).select_from(SignalRecord))
        outcomes = await session.scalar(select(func.count()).select_from(SignalOutcomeRecord))
        feature = await session.scalar(select(DerivedFeatureRecord))
    assert observations == 48
    assert features == 1
    assert signals == 1
    assert outcomes == 1
    assert feature is not None
    assert feature.window_end == _CANDIDATE_AS_OF


async def _truncate(session_factory: async_sessionmaker[AsyncSession]) -> None:
    """清除 WhySignal 自有事实，避免第二次运行误用第一次状态。"""
    async with session_factory() as session, session.begin():
        await session.execute(
            text(
                "TRUNCATE TABLE notification_attempts, evidence_refs, "
                "investigation_attempts, user_feedback, signal_outcomes, signals, "
                "derived_features, market_observations RESTART IDENTITY CASCADE"
            )
        )
