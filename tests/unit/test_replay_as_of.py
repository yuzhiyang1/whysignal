import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path

import pytest
import pytest_asyncio
from sqlalchemy import func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from whysignal.persistence.models import SignalOutcomeRecord, SignalRecord
from whysignal.replay.models import ReplayRequest
from whysignal.replay.service import run_replay

_DEMO_PATH = Path("data/demo/btc_short_crowding.json")
_CANDIDATE_AS_OF = datetime(2026, 8, 1, 0, 30, tzinfo=UTC)


@pytest_asyncio.fixture
async def replay_database_url() -> AsyncIterator[str]:
    """只连接隔离测试库，并在用例前后清空回放涉及的业务表。"""
    database_url = os.getenv("WHYSIGNAL_TEST_DATABASE_URL")
    if database_url is None:
        pytest.skip("需要 WHYSIGNAL_TEST_DATABASE_URL 才能运行 PostgreSQL 回放测试")
    url = make_url(database_url)
    if url.port != 55432 or not (url.database or "").startswith("whysignal_test"):
        pytest.fail("回放测试只允许连接 55432 的 whysignal_test 隔离库")

    engine = create_async_engine(database_url)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    await _truncate_replay_state(factory)
    try:
        yield database_url
    finally:
        await _truncate_replay_state(factory)
        await engine.dispose()


@pytest.mark.asyncio
async def test_replay_hides_future_snapshots_from_feature_rule_and_investigator(
    replay_database_url: str,
    tmp_path: Path,
) -> None:
    """候选链路只能看到 00:30 边界内的七个快照和上下文。"""
    report = await run_replay(
        ReplayRequest(
            dataset_path=_DEMO_PATH,
            database_url=replay_database_url,
            candidate_as_of=_CANDIDATE_AS_OF,
            evaluation_as_of=datetime(2026, 8, 1, 0, 54, 59, tzinfo=UTC),
            semantica_provenance_path=tmp_path / "provenance.db",
            semantica_state_path=tmp_path / "agent-state",
        )
    )

    assert report.candidate_count == 1
    assert report.fake_provider_call_count == 1
    assert len(report.fake_provider_calls) == 1
    call = report.fake_provider_calls[0]
    assert call.as_of == _CANDIDATE_AS_OF
    assert call.market_snapshot_count == 7
    assert call.latest_evidence_at <= _CANDIDATE_AS_OF
    assert call.future_evidence_count == 0
    assert report.citation_correctness_pct == 100


@pytest.mark.asyncio
async def test_outcome_is_embargoed_until_evaluation_due_at(
    replay_database_url: str,
    tmp_path: Path,
) -> None:
    """00:55 前不得写 Outcome，恰到 00:55 才可读取后五个快照并评估。"""
    common = {
        "dataset_path": _DEMO_PATH,
        "database_url": replay_database_url,
        "candidate_as_of": _CANDIDATE_AS_OF,
        "semantica_provenance_path": tmp_path / "provenance.db",
        "semantica_state_path": tmp_path / "agent-state",
    }
    before_due = await run_replay(
        ReplayRequest(
            **common,
            evaluation_as_of=datetime(2026, 8, 1, 0, 54, 59, tzinfo=UTC),
        )
    )

    assert before_due.evaluated_outcome_count == 0
    assert before_due.outcomes == ()
    assert await _count_outcomes(replay_database_url) == 0

    at_due = await run_replay(
        ReplayRequest(
            **common,
            evaluation_as_of=datetime(2026, 8, 1, 0, 55, tzinfo=UTC),
        )
    )

    assert at_due.evaluated_outcome_count == 1
    assert len(at_due.outcomes) == 1
    outcome = at_due.outcomes[0]
    assert outcome.evaluation_due_at == datetime(2026, 8, 1, 0, 55, tzinfo=UTC)
    assert outcome.evaluated_at == datetime(2026, 8, 1, 0, 55, tzinfo=UTC)
    assert outcome.direction == "DOWN"
    assert await _count_outcomes(replay_database_url) == 1


async def _count_outcomes(database_url: str) -> int:
    """读取 Outcome 数和信号终态，验证写入与状态转换在同一事实库完成。"""
    engine = create_async_engine(database_url)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with factory() as session:
            count = await session.scalar(select(func.count()).select_from(SignalOutcomeRecord))
            status = await session.scalar(select(SignalRecord.status))
        assert status == ("EVALUATED" if count else "NOTIFIED")
        return count or 0
    finally:
        await engine.dispose()


async def _truncate_replay_state(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """清理测试库状态，使每次回放都从隔离事实集开始。"""
    async with session_factory() as session, session.begin():
        await session.execute(
            text(
                "TRUNCATE TABLE notification_attempts, evidence_refs, "
                "investigation_attempts, user_feedback, signal_outcomes, signals, "
                "derived_features, market_observations RESTART IDENTITY CASCADE"
            )
        )
