import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from whysignal.api.dependencies import AppDependencies
from whysignal.evidence.models import (
    EvidenceKind,
    EvidenceLineage,
    EvidenceRef,
    EvidenceRelation,
    EvidenceRelationType,
    IntegrityResult,
)
from whysignal.main import create_app
from whysignal.persistence.models import SignalRecord


@pytest_asyncio.fixture
async def session_factory() -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    """连接 55432 隔离测试库，并在用例后清理本任务业务数据。"""
    database_url = os.getenv("WHYSIGNAL_TEST_DATABASE_URL")
    if database_url is None:
        pytest.skip("需要 WHYSIGNAL_TEST_DATABASE_URL 才能运行 API 集成测试")
    url = make_url(database_url)
    if url.port != 55432 or not (url.database or "").startswith("whysignal_test"):
        pytest.fail("API 测试只允许连接 55432 的 whysignal_test 隔离库")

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
async def test_signal_detail_exposes_complete_reasoning_contract(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """详情应一次返回事实、双向证据、未知项、新鲜度与安全声明。"""
    as_of = datetime(2026, 8, 24, 8, 30, tzinfo=UTC)
    observed_at = as_of - timedelta(seconds=12)
    async with session_factory() as session:
        signal = SignalRecord(
            idempotency_key="a" * 64,
            instrument="BTC-USDT-SWAP",
            rule_version="short_crowding.v1",
            window_start=as_of - timedelta(minutes=30),
            window_end=as_of,
            status="NOTIFIED",
            summary="空头拥挤候选观察事件，不构成投资建议。",
            score=1.0,
            snapshot={
                "as_of": as_of.isoformat(),
                "feature": {
                    "latest_observed_at": observed_at.isoformat(),
                    "latest_snapshot_oldest_component_at": observed_at.isoformat(),
                },
                "investigation_result": {
                    "confirmed_facts": [
                        {"claim": "OI 在窗口内上升。", "evidence_refs": ["ref:oi"]}
                    ],
                    "supporting_evidence": [
                        {"claim": "资金费率连续为负。", "evidence_refs": ["ref:funding"]}
                    ],
                    "counter_evidence": [
                        {"claim": "价格尚未明显变化。", "evidence_refs": ["ref:price"]}
                    ],
                    "unknowns": ["外部事件影响未知"],
                    "explanation": "当前只形成值得观察的候选。",
                    "confidence": 0.75,
                    "next_conditions": ["继续观察 OI 与价格是否背离"],
                    "decision": "NOTIFY",
                },
            },
        )
        session.add(signal)
        await session.commit()
        signal_id = signal.id

    app = create_app(dependencies=AppDependencies(session_factory=session_factory))
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get(f"/api/signals/{signal_id}")

    assert response.status_code == 200
    payload = response.json()
    assert payload["confirmed_facts"][0]["claim"] == "OI 在窗口内上升。"
    assert payload["supporting_evidence"][0]["evidence_refs"] == ["ref:funding"]
    assert payload["counter_evidence"][0]["claim"] == "价格尚未明显变化。"
    assert payload["unknowns"] == ["外部事件影响未知"]
    assert payload["confidence"] == 0.75
    assert payload["next_conditions"] == ["继续观察 OI 与价格是否背离"]
    assert payload["data_freshness"] == {
        "as_of": as_of.isoformat().replace("+00:00", "Z"),
        "latest_observed_at": observed_at.isoformat().replace("+00:00", "Z"),
        "age_seconds": 12.0,
        "is_stale": False,
    }
    assert "不构成投资建议" in payload["disclaimer"]
    assert payload["evidence_url"] == f"/api/signals/{signal_id}/evidence"


@pytest.mark.asyncio
async def test_signal_list_filters_status_and_paginates_with_opaque_cursor(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """列表按创建时间倒序分页，游标不暴露数据库偏移或内部 SQL。"""
    as_of = datetime(2026, 8, 24, 9, 0, tzinfo=UTC)
    async with session_factory() as session:
        rows = [
            SignalRecord(
                idempotency_key=character * 64,
                instrument="BTC-USDT-SWAP",
                rule_version="short_crowding.v1",
                window_start=as_of + timedelta(minutes=index * 5),
                window_end=as_of + timedelta(minutes=(index + 1) * 5),
                status=status,
                summary=f"signal-{index}",
                score=0.75,
                snapshot={},
                created_at=as_of + timedelta(seconds=index),
            )
            for index, (character, status) in enumerate(
                (("b", "NOTIFIED"), ("c", "SUPPRESSED"), ("d", "NOTIFIED"))
            )
        ]
        session.add_all(rows)
        await session.commit()

    app = create_app(dependencies=AppDependencies(session_factory=session_factory))
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        first = await client.get("/api/signals", params={"status": "NOTIFIED", "limit": 1})
        second = await client.get(
            "/api/signals",
            params={
                "status": "NOTIFIED",
                "limit": 1,
                "cursor": first.json()["next_cursor"],
            },
        )

    assert first.status_code == 200
    assert [item["summary"] for item in first.json()["items"]] == ["signal-2"]
    assert first.json()["next_cursor"] is not None
    assert second.status_code == 200
    assert [item["summary"] for item in second.json()["items"]] == ["signal-0"]
    assert second.json()["next_cursor"] is None


@pytest.mark.asyncio
async def test_signal_evidence_returns_lineage_and_integrity_without_storage_path(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """依据接口只暴露稳定实体与关系，不泄漏 Semantica 本地存储路径。"""
    as_of = datetime(2026, 8, 24, 10, 0, tzinfo=UTC)
    source_ref = EvidenceRef(
        entity_id=f"whysignal:observation:{'1' * 64}",
        kind=EvidenceKind.OBSERVATION,
        occurred_at=as_of - timedelta(seconds=10),
        content_hash="2" * 64,
    )
    decision_ref = EvidenceRef(
        entity_id=f"whysignal:agentdecision:{'3' * 64}",
        kind=EvidenceKind.AGENT_DECISION,
        occurred_at=as_of,
        content_hash="4" * 64,
    )
    evidence = StaticEvidenceReader(
        EvidenceLineage(
            root_ref=decision_ref,
            refs=(source_ref, decision_ref),
            relations=(
                EvidenceRelation(
                    relation_type=EvidenceRelationType.USED,
                    subject_id=decision_ref.entity_id,
                    object_id=source_ref.entity_id,
                ),
            ),
        )
    )
    async with session_factory() as session:
        signal = SignalRecord(
            idempotency_key="e" * 64,
            instrument="BTC-USDT-SWAP",
            rule_version="short_crowding.v1",
            window_start=as_of - timedelta(minutes=30),
            window_end=as_of,
            status="NOTIFIED",
            summary="可追溯信号",
            score=1.0,
            snapshot={
                "decision_ref": {
                    "entity_id": decision_ref.entity_id,
                    "kind": decision_ref.kind.value,
                    "occurred_at": decision_ref.occurred_at.isoformat(),
                    "content_hash": decision_ref.content_hash,
                }
            },
        )
        session.add(signal)
        await session.commit()
        signal_id = signal.id

    app = create_app(
        dependencies=AppDependencies(
            session_factory=session_factory,
            evidence_port=evidence,  # type: ignore[arg-type] - 只替换读取边界
        )
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get(f"/api/signals/{signal_id}/evidence")

    assert response.status_code == 200
    assert response.json()["root_ref"]["entity_id"] == decision_ref.entity_id
    assert response.json()["references"][0]["entity_id"] == source_ref.entity_id
    assert response.json()["relations"][0]["relation_type"] == "used"
    assert response.json()["integrity"] == {"valid": True, "checked_entries": 2}
    assert "storage" not in response.text.lower()
    assert "path" not in response.text.lower()


class StaticEvidenceReader:
    """API 用例使用的只读 EvidencePort 边界替身。"""

    def __init__(self, lineage: EvidenceLineage) -> None:
        self._lineage = lineage

    def get_lineage(self, ref: EvidenceRef) -> EvidenceLineage:
        """断言路由按快照根引用读取依据链。"""
        assert ref == self._lineage.root_ref
        return self._lineage

    def verify_integrity(self, ref: EvidenceRef) -> IntegrityResult:
        """返回不包含内部失败文本的完整性摘要。"""
        assert ref == self._lineage.root_ref
        return IntegrityResult(ref=ref, valid=True, checked_entries=2)


@pytest.mark.asyncio
async def test_feedback_is_idempotent_but_rejects_same_key_with_different_payload(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """同类反馈合法重试返回原记录，改写评论则稳定返回 409 冲突。"""
    as_of = datetime(2026, 8, 24, 10, 30, tzinfo=UTC)
    async with session_factory() as session:
        signal = SignalRecord(
            idempotency_key="f" * 64,
            instrument="BTC-USDT-SWAP",
            rule_version="short_crowding.v1",
            window_start=as_of - timedelta(minutes=30),
            window_end=as_of,
            status="NOTIFIED",
            summary="等待反馈的信号",
            score=0.75,
            snapshot={},
        )
        session.add(signal)
        await session.commit()
        signal_id = signal.id

    app = create_app(dependencies=AppDependencies(session_factory=session_factory))
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        first = await client.post(
            f"/api/signals/{signal_id}/feedback",
            json={"feedback_type": "VALUABLE", "comment": "解释清晰"},
        )
        retry = await client.post(
            f"/api/signals/{signal_id}/feedback",
            json={"feedback_type": "VALUABLE", "comment": "解释清晰"},
        )
        conflict = await client.post(
            f"/api/signals/{signal_id}/feedback",
            json={"feedback_type": "VALUABLE", "comment": "改成另一条评价"},
        )

    assert first.status_code == 201
    assert retry.status_code == 200
    assert retry.json()["id"] == first.json()["id"]
    assert conflict.status_code == 409
    assert conflict.json()["detail"]["code"] == "FEEDBACK_IDEMPOTENCY_CONFLICT"


@pytest.mark.asyncio
async def test_api_errors_are_stably_classified_and_replay_is_not_exposed(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """404、422 使用固定错误码，Task 7 不提前暴露 replay 占位路由。"""
    app = create_app(dependencies=AppDependencies(session_factory=session_factory))
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        missing = await client.get("/api/signals/00000000-0000-0000-0000-000000000000")
        invalid_id = await client.get("/api/signals/not-a-uuid")
        invalid_cursor = await client.get("/api/signals", params={"cursor": "not-base64!"})
        replay = await client.post("/api/replays", json={})

    assert missing.status_code == 404
    assert missing.json()["detail"]["code"] == "SIGNAL_NOT_FOUND"
    assert invalid_id.status_code == 422
    assert invalid_id.json()["detail"]["code"] == "VALIDATION_ERROR"
    assert invalid_cursor.status_code == 422
    assert invalid_cursor.json()["detail"]["code"] == "INVALID_CURSOR"
    assert replay.status_code == 404


@pytest.mark.asyncio
async def test_injected_dependencies_follow_application_lifecycle(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """测试注入不创建真实外部资源，应用 lifespan 仍负责启动和等待关闭。"""
    scheduler = RecordingScheduler()
    app = create_app(
        dependencies=AppDependencies(
            session_factory=session_factory,
            scheduler=scheduler,
        )
    )

    async with app.router.lifespan_context(app):
        assert scheduler.started is True
        assert scheduler.stopped is False

    assert scheduler.stopped is True


class RecordingScheduler:
    """验证应用工厂依赖生命周期的轻量替身。"""

    def __init__(self) -> None:
        self.started = False
        self.stopped = False

    def start(self) -> None:
        """记录应用启动。"""
        self.started = True

    async def shutdown(self) -> None:
        """记录应用已等待调度器关闭。"""
        self.stopped = True
