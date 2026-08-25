import json
import os
import sqlite3
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest
import pytest_asyncio
from sqlalchemy import func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from whysignal.evidence.models import EvidenceKind, EvidenceRef, EvidenceRelationType
from whysignal.evidence.semantica_adapter import SemanticaAdapter
from whysignal.persistence.models import (
    PostDecisionEvidenceOutboxRecord,
    SignalOutcomeRecord,
    SignalRecord,
)
from whysignal.replay.models import ReplayRequest, ReplaySnapshot
from whysignal.replay.service import run_replay, summarize_candidate_attempts

_DEMO_PATH = Path("data/demo/btc_short_crowding.json")
_CANDIDATE_AS_OF = datetime(2026, 8, 1, 0, 30, tzinfo=UTC)


def test_candidate_attempt_statistics_count_repeated_idempotency_keys() -> None:
    """重复数必须来自真实候选尝试键，不能由报告层写死。"""
    first_key = "a" * 64
    second_key = "b" * 64
    stats = summarize_candidate_attempts((first_key, first_key, second_key))

    assert stats.attempt_count == 3
    assert stats.unique_accepted_count == 2
    assert stats.duplicate_count == 1


@pytest.mark.parametrize(
    ("field_name", "value"),
    [
        ("price", "NaN"),
        ("volume_24h", "Infinity"),
        ("open_interest", "-Infinity"),
        ("price", "0"),
        ("volume_24h", "-1"),
        ("open_interest", "0"),
        ("funding_rate", "NaN"),
    ],
)
def test_replay_boundary_rejects_non_finite_or_non_positive_market_values(
    field_name: str,
    value: str,
) -> None:
    """回放入口与 live 一致拒绝非法数值，但 funding 仍允许有限零或负值。"""
    payload: dict[str, object] = {
        "collection_slot_at": datetime(2026, 8, 1, tzinfo=UTC),
        "observed_at": datetime(2026, 8, 1, tzinfo=UTC),
        "price": "100",
        "volume_24h": "1000",
        "open_interest": "300",
        "funding_rate": "-0.0001",
    }
    payload[field_name] = value

    with pytest.raises(ValueError, match="finite|有限|正数"):
        ReplaySnapshot.model_validate(payload)

    for funding_rate in ("0", "-0.0001"):
        valid_payload = {**payload, field_name: "100", "funding_rate": funding_rate}
        ReplaySnapshot.model_validate(valid_payload)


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
async def test_suppress_count_comes_from_real_investigation_decision(
    replay_database_url: str,
    tmp_path: Path,
) -> None:
    """反向上下文超过规则支持项时，真实 Fake Provider 决策必须计入压制数。"""
    payload = json.loads(_DEMO_PATH.read_text(encoding="utf-8"))
    payload["contexts"] = [
        {
            "external_id": f"synthetic-counter-{index}",
            "occurred_at": f"2026-08-01T00:{20 + index:02d}:00Z",
            "fact": f"合成演示反向上下文 {index}",
            "role": "COUNTER",
        }
        for index in range(7)
    ]
    suppress_dataset = tmp_path / "suppress-demo.json"
    suppress_dataset.write_text(
        json.dumps(payload, ensure_ascii=False),
        encoding="utf-8",
    )

    report = await run_replay(
        ReplayRequest(
            dataset_path=suppress_dataset,
            database_url=replay_database_url,
            candidate_as_of=_CANDIDATE_AS_OF,
            evaluation_as_of=datetime(2026, 8, 1, 0, 54, 59, tzinfo=UTC),
            semantica_provenance_path=tmp_path / "provenance.db",
            semantica_state_path=tmp_path / "agent-state",
        )
    )

    assert report.candidate_count == 1
    assert report.suppressed_count == 1
    assert report.notification_count == 0
    assert report.notification_count_definition == "NOTIFIED_DECISION_COUNT"


@pytest.mark.asyncio
async def test_semantica_outcome_failure_keeps_pg_fact_pending_until_recovery(
    replay_database_url: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Semantica 写入失败时 PG 事实不丢，但完成状态必须等待幂等恢复。"""
    request = ReplayRequest(
        dataset_path=_DEMO_PATH,
        database_url=replay_database_url,
        candidate_as_of=_CANDIDATE_AS_OF,
        evaluation_as_of=datetime(2026, 8, 1, 0, 55, tzinfo=UTC),
        semantica_provenance_path=tmp_path / "provenance.db",
        semantica_state_path=tmp_path / "agent-state",
    )
    original = SemanticaAdapter.record_outcome

    def _fail_outcome(*args: object, **kwargs: object) -> object:
        del args, kwargs
        raise RuntimeError("injected Semantica outcome failure")

    monkeypatch.setattr(SemanticaAdapter, "record_outcome", _fail_outcome)
    with pytest.raises(RuntimeError, match="PENDING"):
        await run_replay(request)

    pending_count, pending_status, pending_outbox = await _read_outcome_state(
        replay_database_url
    )
    assert pending_count == 1
    assert pending_status == "NOTIFIED"
    assert pending_outbox.status == "PENDING"
    assert pending_outbox.evidence_ref is None
    assert _count_semantica_outcomes(request.semantica_provenance_path) == 0

    monkeypatch.setattr(SemanticaAdapter, "record_outcome", original)
    report = await run_replay(request)

    assert report.evaluated_outcome_count == 1
    assert await _count_outcomes(replay_database_url) == 1
    assert _count_semantica_outcomes(request.semantica_provenance_path) == 1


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
    assert _count_semantica_outcomes(common["semantica_provenance_path"]) == 0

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
    assert outcome.realized_return_pct == Decimal("-1.4925")
    assert outcome.max_abs_move_pct == Decimal("1.4925")
    assert await _count_outcomes(replay_database_url) == 1
    record = await _read_outcome(replay_database_url)
    _, _, recorded_outbox = await _read_outcome_state(replay_database_url)
    outcome_ref = _evidence_ref(recorded_outbox.evidence_ref)
    restarted = SemanticaAdapter(
        common["semantica_provenance_path"],
        common["semantica_state_path"],
    )
    lineage = restarted.get_lineage(outcome_ref)
    entry = next(item for item in lineage.entries if item.ref == outcome_ref)
    derived_ids = set(lineage.related_ids(EvidenceRelationType.WAS_DERIVED_FROM))
    refs_by_id = {item.entity_id: item for item in lineage.refs}
    candidate_refs = [
        refs_by_id[entity_id]
        for entity_id in derived_ids
        if refs_by_id[entity_id].kind is EvidenceKind.SIGNAL_CANDIDATE
    ]
    observation_refs = [
        refs_by_id[entity_id]
        for entity_id in derived_ids
        if refs_by_id[entity_id].kind is EvidenceKind.OBSERVATION
    ]

    assert outcome.evidence_ref == outcome_ref.entity_id
    assert outcome_ref.kind is EvidenceKind.OUTCOME
    assert entry.metadata["signal_id"] == str(record.signal_id)
    assert entry.metadata["outcome_id"] == str(record.id)
    assert entry.metadata["evaluation_as_of"] == "2026-08-01T00:55:00+00:00"
    assert entry.metadata["evaluation_due_at"] == "2026-08-01T00:55:00+00:00"
    assert len(candidate_refs) == 1
    assert len(observation_refs) == 6
    assert derived_ids == {
        candidate_refs[0].entity_id,
        *(item.entity_id for item in observation_refs),
    }
    assert restarted.verify_integrity(outcome_ref).valid is True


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


async def _read_outcome(database_url: str) -> SignalOutcomeRecord:
    """读取唯一 Outcome，验证 PG 到 Semantica 的稳定引用。"""
    engine = create_async_engine(database_url)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with factory() as session:
            record = await session.scalar(select(SignalOutcomeRecord))
        assert record is not None
        return record
    finally:
        await engine.dispose()


async def _read_outcome_state(
    database_url: str,
) -> tuple[int, str | None, PostDecisionEvidenceOutboxRecord]:
    """读取 PG-first Outcome、信号状态及其唯一证据 outbox。"""
    engine = create_async_engine(database_url)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with factory() as session:
            count = await session.scalar(select(func.count()).select_from(SignalOutcomeRecord))
            status = await session.scalar(select(SignalRecord.status))
            outbox = await session.scalar(
                select(PostDecisionEvidenceOutboxRecord).where(
                    PostDecisionEvidenceOutboxRecord.aggregate_kind == "OUTCOME"
                )
            )
        assert outbox is not None
        return count or 0, status, outbox
    finally:
        await engine.dispose()


def _evidence_ref(payload: object) -> EvidenceRef:
    """从 PostgreSQL Outcome 快照恢复稳定 EvidenceRef。"""
    assert isinstance(payload, dict)
    return EvidenceRef(
        entity_id=str(payload["entity_id"]),
        kind=EvidenceKind(str(payload["kind"])),
        occurred_at=datetime.fromisoformat(str(payload["occurred_at"])),
        content_hash=str(payload["content_hash"]),
    )


def _count_semantica_outcomes(provenance_path: object) -> int:
    """直接读取真实 Semantica SQLite，确认 embargo 前没有 Outcome 实体。"""
    with sqlite3.connect(Path(provenance_path)) as connection:
        row = connection.execute(
            "SELECT count(*) FROM provenance WHERE entity_type = 'Outcome'"
        ).fetchone()
    assert row is not None
    return int(row[0])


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
