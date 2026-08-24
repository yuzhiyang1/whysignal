import base64
import hmac
import json
import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

import whysignal.main as main_module
from whysignal.api.dependencies import AppDependencies
from whysignal.config import Settings
from whysignal.evidence.models import (
    EvidenceDecision,
    EvidenceKind,
    EvidenceLineage,
    EvidenceLineageEntry,
    EvidenceObservation,
    EvidenceRef,
    EvidenceRelation,
    EvidenceRelationType,
    IntegrityResult,
)
from whysignal.evidence.semantica_adapter import SemanticaAdapter
from whysignal.main import create_app
from whysignal.persistence.models import (
    PostDecisionEvidenceOutboxRecord,
    SignalRecord,
    UserFeedbackRecord,
)

_TEST_CURSOR_SECRET = "test-only-cursor-secret-with-at-least-32-bytes"
_OLD_PUBLIC_CURSOR_SECRET = "whysignal-demo-cursor-secret-change-me"


def _test_settings(*, cursor_secret: str = _TEST_CURSOR_SECRET) -> Settings:
    """为每个 API 用例显式注入测试专用游标签名密钥。"""
    return Settings(cursor_secret=cursor_secret)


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
                "validation_status": "UNVALIDATED_DEMO_DEFAULT",
                "rule_config": {
                    "validation_status": "UNVALIDATED_DEMO_DEFAULT",
                    "max_staleness_seconds": 15,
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
                    "supporting_evidence": [
                        {
                            "claim": "资金费率连续为负。",
                            "evidence_refs": [f"whysignal:observation:{'2' * 64}"],
                        }
                    ],
                    "counter_evidence": [
                        {
                            "claim": "价格尚未明显变化。",
                            "evidence_refs": [f"whysignal:observation:{'3' * 64}"],
                        }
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

    app = create_app(
        _test_settings(),
        dependencies=AppDependencies(session_factory=session_factory),
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get(f"/api/signals/{signal_id}")

    assert response.status_code == 200
    payload = response.json()
    assert payload["confirmed_facts"][0]["claim"] == "OI 在窗口内上升。"
    assert payload["supporting_evidence"][0]["evidence_refs"] == [
        f"whysignal:observation:{'2' * 64}"
    ]
    assert payload["counter_evidence"][0]["claim"] == "价格尚未明显变化。"
    assert payload["unknowns"] == ["外部事件影响未知"]
    assert payload["confidence"] == 0.75
    assert payload["next_conditions"] == ["继续观察 OI 与价格是否背离"]
    assert payload["data_freshness"] == {
        "as_of": as_of.isoformat().replace("+00:00", "Z"),
        "latest_observed_at": observed_at.isoformat().replace("+00:00", "Z"),
        "oldest_component_observed_at": observed_at.isoformat().replace("+00:00", "Z"),
        "age_seconds": 12.0,
        "is_stale": False,
        "threshold_seconds": 15.0,
    }
    assert payload["pending"] is False
    assert payload["validation_status"] == "UNVALIDATED_DEMO_DEFAULT"
    assert payload["validation_warning"] == "演示阈值，未经历史验证"
    assert "不构成投资建议" in payload["disclaimer"]
    assert payload["evidence_url"] == f"/api/signals/{signal_id}/evidence"


@pytest.mark.asyncio
async def test_investigating_is_explicitly_pending_and_corrupt_terminal_fails_closed(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """调查中不是空终态；终态缺少严格 InvestigationResult 时返回稳定 409。"""
    as_of = datetime(2026, 8, 24, 8, 45, tzinfo=UTC)
    base_snapshot = {
        "as_of": as_of.isoformat(),
        "validation_status": "UNVALIDATED_DEMO_DEFAULT",
        "rule_config": {
            "validation_status": "UNVALIDATED_DEMO_DEFAULT",
            "max_staleness_seconds": 20,
        },
        "feature": {
            "latest_observed_at": (as_of - timedelta(seconds=5)).isoformat(),
            "latest_snapshot_oldest_component_at": (
                as_of - timedelta(seconds=8)
            ).isoformat(),
        },
    }
    async with session_factory() as session:
        investigating = SignalRecord(
            idempotency_key="1" * 64,
            instrument="BTC-USDT-SWAP",
            rule_version="short_crowding.v1",
            window_start=as_of - timedelta(minutes=30),
            window_end=as_of,
            status="INVESTIGATING",
            summary="调查中的候选",
            score=0.8,
            snapshot=base_snapshot,
        )
        corrupt = SignalRecord(
            idempotency_key="2" * 64,
            instrument="BTC-USDT-SWAP",
            rule_version="short_crowding.v1",
            window_start=as_of - timedelta(minutes=25),
            window_end=as_of + timedelta(minutes=5),
            status="NOTIFIED",
            summary="损坏的终态",
            score=0.9,
            snapshot={**base_snapshot, "investigation_result": {}},
        )
        session.add_all((investigating, corrupt))
        await session.commit()

    app = create_app(
        _test_settings(),
        dependencies=AppDependencies(session_factory=session_factory),
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        pending = await client.get(f"/api/signals/{investigating.id}")
        invalid = await client.get(f"/api/signals/{corrupt.id}")

    assert pending.status_code == 200
    assert pending.json()["pending"] is True
    assert pending.json()["explanation"] == "调查处理中"
    assert pending.json()["confidence"] is None
    assert invalid.status_code == 409
    assert invalid.json()["detail"]["code"] == "SIGNAL_SNAPSHOT_INVALID"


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
                snapshot={"validation_status": "UNVALIDATED_DEMO_DEFAULT"},
                created_at=as_of + timedelta(seconds=index),
            )
            for index, (character, status) in enumerate(
                (("b", "NOTIFIED"), ("c", "SUPPRESSED"), ("d", "NOTIFIED"))
            )
        ]
        session.add_all(rows)
        await session.commit()

    app = create_app(
        _test_settings(),
        dependencies=AppDependencies(session_factory=session_factory),
    )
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
        cursor = first.json()["next_cursor"]
        assert cursor is not None
        tampered = await client.get(
            "/api/signals",
            params={"status": "NOTIFIED", "cursor": cursor[:-1] + "A"},
        )
        cross_status = await client.get(
            "/api/signals",
            params={"status": "SUPPRESSED", "cursor": cursor},
        )
        encoded_payload = cursor.split(".", maxsplit=1)[0]
        raw_payload = base64.urlsafe_b64decode(
            encoded_payload + "=" * (-len(encoded_payload) % 4)
        )
        old_signature = hmac.new(
            _OLD_PUBLIC_CURSOR_SECRET.encode(), raw_payload, sha256
        ).digest()
        forged_with_old_default = (
            f"{encoded_payload}."
            f"{base64.urlsafe_b64encode(old_signature).decode().rstrip('=')}"
        )
        old_default_forgery = await client.get(
            "/api/signals",
            params={"status": "NOTIFIED", "cursor": forged_with_old_default},
        )

    assert first.status_code == 200
    assert [item["summary"] for item in first.json()["items"]] == ["signal-2"]
    assert first.json()["next_cursor"] is not None
    assert second.status_code == 200
    assert [item["summary"] for item in second.json()["items"]] == ["signal-0"]
    assert second.json()["next_cursor"] is None
    assert tampered.status_code == 422
    assert tampered.json()["detail"]["code"] == "INVALID_CURSOR"
    assert cross_status.status_code == 422
    assert cross_status.json()["detail"]["code"] == "INVALID_CURSOR"
    assert old_default_forgery.status_code == 422
    assert old_default_forgery.json()["detail"]["code"] == "INVALID_CURSOR"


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
            entries=(
                EvidenceLineageEntry(
                    ref=source_ref,
                    source="okx-public-api",
                    formula_version=None,
                    rule_version=None,
                    agent_decision=None,
                ),
                EvidenceLineageEntry(
                    ref=decision_ref,
                    source="whysignal:agent-decision",
                    formula_version=None,
                    rule_version="short_crowding.v1",
                    agent_decision="INCONCLUSIVE",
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
        _test_settings(),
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
    assert response.json()["references"][0]["source"] == "okx-public-api"
    assert response.json()["references"][0]["formula_version"] is None
    assert response.json()["root_ref"]["source"] == "whysignal:agent-decision"
    assert response.json()["root_ref"]["rule_version"] == "short_crowding.v1"
    assert response.json()["root_ref"]["agent_decision"] == "INCONCLUSIVE"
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
async def test_recorded_post_decision_row_without_ref_fails_closed(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """RECORDED outbox 若缺少稳定引用，依据 API 不能静默忽略该损坏 root。"""
    as_of = datetime(2026, 8, 24, 10, 16, tzinfo=UTC)
    decision_ref = EvidenceRef(
        entity_id=f"whysignal:agentdecision:{'3' * 64}",
        kind=EvidenceKind.AGENT_DECISION,
        occurred_at=as_of,
        content_hash="4" * 64,
    )
    lineage = EvidenceLineage(
        root_ref=decision_ref,
        refs=(decision_ref,),
        relations=(),
    )
    async with session_factory() as session, session.begin():
        signal = SignalRecord(
            idempotency_key="3" * 64,
            instrument="BTC-USDT-SWAP",
            rule_version="short_crowding.v1",
            window_start=as_of - timedelta(minutes=30),
            window_end=as_of,
            status="NOTIFIED",
            summary="包含损坏事后依据的信号",
            score=0.8,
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
        await session.flush()
        session.add(
            PostDecisionEvidenceOutboxRecord(
                signal_id=signal.id,
                aggregate_kind="USER_FEEDBACK",
                aggregate_id=signal.id,
                status="RECORDED",
                payload={},
                evidence_ref=None,
            )
        )
    app = create_app(
        _test_settings(),
        dependencies=AppDependencies(
            session_factory=session_factory,
            evidence_port=StaticEvidenceReader(lineage),  # type: ignore[arg-type]
        ),
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get(f"/api/signals/{signal.id}/evidence")

    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "EVIDENCE_INTEGRITY_FAILED"


@pytest.mark.asyncio
async def test_evidence_integrity_failure_is_closed_without_lineage_leak(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """根证据被篡改时返回稳定错误，并且不得继续读取或返回 lineage。"""
    as_of = datetime(2026, 8, 24, 10, 15, tzinfo=UTC)
    decision_ref = EvidenceRef(
        entity_id=f"whysignal:agentdecision:{'8' * 64}",
        kind=EvidenceKind.AGENT_DECISION,
        occurred_at=as_of,
        content_hash="9" * 64,
    )
    evidence = TamperedEvidenceReader(decision_ref)
    async with session_factory() as session:
        signal = SignalRecord(
            idempotency_key="8" * 64,
            instrument="BTC-USDT-SWAP",
            rule_version="short_crowding.v1",
            window_start=as_of - timedelta(minutes=30),
            window_end=as_of,
            status="NOTIFIED",
            summary="被篡改依据的信号",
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
        _test_settings(),
        dependencies=AppDependencies(
            session_factory=session_factory,
            evidence_port=evidence,  # type: ignore[arg-type] - 只替换同步存储边界
        )
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get(f"/api/signals/{signal_id}/evidence")

    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "EVIDENCE_INTEGRITY_FAILED"
    assert evidence.lineage_calls == 0
    assert decision_ref.entity_id not in response.text


class TamperedEvidenceReader:
    """模拟完整性失败，并记录是否错误读取了 lineage。"""

    def __init__(self, root_ref: EvidenceRef) -> None:
        self._root_ref = root_ref
        self.lineage_calls = 0

    def verify_integrity(self, ref: EvidenceRef) -> IntegrityResult:
        """返回 fail-closed 的篡改结果。"""
        assert ref == self._root_ref
        return IntegrityResult(ref=ref, valid=False, checked_entries=1)

    def get_lineage(self, ref: EvidenceRef) -> EvidenceLineage:
        """此方法不应被完整性失败路径调用。"""
        del ref
        self.lineage_calls += 1
        raise AssertionError("完整性失败后不得读取 lineage")


@pytest.mark.asyncio
async def test_semantica_tamper_is_rejected_by_evidence_api(
    session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """真实 Semantica 决策状态被篡改后，HTTP API 必须 fail closed。"""
    as_of = datetime(2026, 8, 24, 10, 20, tzinfo=UTC)
    provenance_path = tmp_path / "provenance.db"
    state_path = tmp_path / "agent_state"
    adapter = SemanticaAdapter(provenance_path, state_path)
    observation_ref = adapter.record_observation(
        EvidenceObservation(
            external_id="okx:price:tamper-api",
            observed_at=as_of - timedelta(seconds=5),
            source="okx-public-api",
            content_hash=sha256(b"price:64000").hexdigest(),
            metadata={"kind": "PRICE", "value": "64000"},
        )
    )
    decision_ref = adapter.record_decision(
        EvidenceDecision(
            external_id="decision:tamper-api",
            decided_at=as_of,
            outcome="INCONCLUSIVE",
            reasoning="仍需继续观察。",
            confidence=0.6,
            content_hash=sha256(b"decision:tamper-api").hexdigest(),
            metadata={"rule_version": "short_crowding.v1"},
        ),
        [observation_ref],
    )
    adapter.flush()
    generation = (state_path / "CURRENT").read_text(encoding="utf-8").strip()
    graph_path = state_path / generation / "context_graph.json"
    graph = json.loads(graph_path.read_text(encoding="utf-8"))
    decision_node = next(
        node for node in graph["nodes"] if node["id"] == decision_ref.entity_id
    )
    decision_node["properties"]["reasoning"] = "tampered-secret-lineage"
    graph_path.write_text(json.dumps(graph, ensure_ascii=False), encoding="utf-8")
    tampered_adapter = SemanticaAdapter(provenance_path, state_path)

    async with session_factory() as session:
        signal = SignalRecord(
            idempotency_key="9" * 64,
            instrument="BTC-USDT-SWAP",
            rule_version="short_crowding.v1",
            window_start=as_of - timedelta(minutes=30),
            window_end=as_of,
            status="INCONCLUSIVE",
            summary="Semantica 篡改验证",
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
        _test_settings(),
        dependencies=AppDependencies(
            session_factory=session_factory,
            evidence_port=tampered_adapter,
        )
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get(f"/api/signals/{signal_id}/evidence")

    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "EVIDENCE_INTEGRITY_FAILED"
    assert "tampered-secret-lineage" not in response.text
    assert decision_ref.entity_id not in response.text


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
            snapshot={
                "decision_ref": {
                    "entity_id": f"whysignal:agentdecision:{'1' * 64}",
                    "kind": "AgentDecision",
                    "occurred_at": as_of.isoformat(),
                    "content_hash": "2" * 64,
                }
            },
        )
        session.add(signal)
        await session.commit()
        signal_id = signal.id

    app = create_app(
        _test_settings(),
        dependencies=AppDependencies(session_factory=session_factory),
    )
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
    async with session_factory() as session:
        feedback_count = await session.scalar(
            select(func.count()).select_from(UserFeedbackRecord)
        )
        outbox_count = await session.scalar(
            select(func.count()).select_from(PostDecisionEvidenceOutboxRecord)
        )

    assert first.status_code == 201
    assert retry.status_code == 200
    assert retry.json()["id"] == first.json()["id"]
    assert conflict.status_code == 409
    assert conflict.json()["detail"]["code"] == "FEEDBACK_IDEMPOTENCY_CONFLICT"
    assert feedback_count == 1
    assert outbox_count == 1


@pytest.mark.asyncio
async def test_feedback_without_agent_decision_creates_no_unrecoverable_fact(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """反馈必须挂接真实 AgentDecision；未完成调查时不得留下永久 pending outbox。"""
    as_of = datetime(2026, 8, 24, 10, 35, tzinfo=UTC)
    async with session_factory() as session, session.begin():
        signal = SignalRecord(
            idempotency_key="e" * 64,
            instrument="BTC-USDT-SWAP",
            rule_version="short_crowding.v1",
            window_start=as_of - timedelta(minutes=30),
            window_end=as_of,
            status="INVESTIGATING",
            summary="尚未形成决定",
            score=0.5,
            snapshot={},
        )
        session.add(signal)
    app = create_app(
        _test_settings(),
        dependencies=AppDependencies(session_factory=session_factory),
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.post(
            f"/api/signals/{signal.id}/feedback",
            json={"feedback_type": "NOISE", "comment": "尚无决定可评价"},
        )

    async with session_factory() as session:
        feedback_count = await session.scalar(
            select(func.count()).select_from(UserFeedbackRecord)
        )
        outbox_count = await session.scalar(
            select(func.count()).select_from(PostDecisionEvidenceOutboxRecord)
        )
    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "FEEDBACK_DECISION_NOT_READY"
    assert feedback_count == 0
    assert outbox_count == 0


@pytest.mark.asyncio
async def test_api_errors_are_stable_and_replay_rejects_all_injected_inputs(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """受限 replay 不接受路径、URL、标的或证据位置等调用方参数。"""
    app = create_app(
        _test_settings(),
        dependencies=AppDependencies(session_factory=session_factory),
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        missing = await client.get("/api/signals/00000000-0000-0000-0000-000000000000")
        invalid_id = await client.get("/api/signals/not-a-uuid")
        invalid_cursor = await client.get("/api/signals", params={"cursor": "not-base64!"})
        replay = await client.post("/api/replays", json={})
        query_injected = await client.post(
            "/api/replays",
            params={"database_url": "postgresql://attacker.invalid/db"},
            json={},
        )
        injected = [
            await client.post("/api/replays", json={name: value})
            for name, value in (
                ("dataset_path", "C:/secret/demo.json"),
                ("database_url", "postgresql://attacker.invalid/db"),
                ("semantica_provenance_path", "C:/secret/evidence.db"),
                ("instrument", "ETH-USDT-SWAP"),
            )
        ]

    assert missing.status_code == 404
    assert missing.json()["detail"]["code"] == "SIGNAL_NOT_FOUND"
    assert invalid_id.status_code == 422
    assert invalid_id.json()["detail"]["code"] == "VALIDATION_ERROR"
    assert invalid_cursor.status_code == 422
    assert invalid_cursor.json()["detail"]["code"] == "INVALID_CURSOR"
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "REPLAY_NOT_READY"
    assert query_injected.status_code == 422
    assert query_injected.json()["detail"]["code"] == "VALIDATION_ERROR"
    assert "attacker.invalid" not in query_injected.text
    assert all(item.status_code == 422 for item in injected)
    assert all(item.json()["detail"]["code"] == "VALIDATION_ERROR" for item in injected)
    assert not any(
        secret in item.text
        for item in injected
        for secret in ("C:/secret", "attacker.invalid", "ETH-USDT-SWAP")
    )


@pytest.mark.asyncio
async def test_injected_dependencies_follow_application_lifecycle(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """测试注入不创建真实外部资源，应用 lifespan 仍负责启动和等待关闭。"""
    scheduler = RecordingScheduler()
    app = create_app(
        _test_settings(),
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


@pytest.mark.asyncio
async def test_lifecycle_closes_dependencies_when_scheduler_start_fails(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """scheduler.start 也必须位于保护范围，部分启动失败仍关闭所有已建资源。"""
    scheduler = StartFailingScheduler()
    closed = False

    async def close() -> None:
        """记录依赖资源已关闭。"""
        nonlocal closed
        closed = True

    app = create_app(
        _test_settings(),
        dependencies=AppDependencies(
            session_factory=session_factory,
            scheduler=scheduler,
            close=close,
        )
    )

    with pytest.raises(RuntimeError, match="scheduler start failed"):
        async with app.router.lifespan_context(app):
            pass

    assert scheduler.shutdown_called is True
    assert closed is True


class StartFailingScheduler:
    """启动中失败但仍支持幂等 shutdown 的调度器替身。"""

    def __init__(self) -> None:
        self.shutdown_called = False

    def start(self) -> None:
        """模拟 APScheduler 启动失败。"""
        raise RuntimeError("scheduler start failed")

    async def shutdown(self) -> None:
        """记录启动失败后的补偿关闭。"""
        self.shutdown_called = True


@pytest.mark.asyncio
async def test_lifecycle_closes_dependencies_when_scheduler_shutdown_fails(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """scheduler shutdown 抛错也不能阻止后续 HTTP/DB 资源关闭。"""
    scheduler = ShutdownFailingScheduler()
    closed = False

    async def close() -> None:
        """记录 scheduler 之后的资源关闭。"""
        nonlocal closed
        closed = True

    app = create_app(
        _test_settings(),
        dependencies=AppDependencies(
            session_factory=session_factory,
            scheduler=scheduler,
            close=close,
        )
    )

    with pytest.raises(RuntimeError, match="scheduler shutdown failed"):
        async with app.router.lifespan_context(app):
            pass

    assert closed is True


class ShutdownFailingScheduler:
    """正常启动但关闭失败的调度器替身。"""

    def start(self) -> None:
        """模拟成功启动。"""

    async def shutdown(self) -> None:
        """模拟关闭异常。"""
        raise RuntimeError("scheduler shutdown failed")


@pytest.mark.asyncio
async def test_partial_runtime_construction_closes_every_created_resource(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """后续构造失败且某个 close 也抛错时，其他 HTTP 与 DB 资源仍全部关闭。"""
    closed: list[str] = []

    class FakeEngine:
        """记录连接池关闭。"""

        async def dispose(self) -> None:
            """模拟数据库资源关闭。"""
            closed.append("engine")

    class FakeOkx:
        """记录 OKX HTTP 客户端关闭。"""

        async def aclose(self) -> None:
            """模拟 OKX 资源关闭。"""
            closed.append("okx")

    class FakeFeishu:
        """模拟关闭异常的飞书客户端。"""

        def __init__(self, webhook_url: str) -> None:
            assert "fixed-token" in webhook_url

        async def aclose(self) -> None:
            """先记录再抛错，验证 ExitStack 仍继续 unwinding。"""
            closed.append("feishu")
            raise RuntimeError("feishu close failed")

    monkeypatch.setattr(
        main_module,
        "create_session_factory",
        lambda database_url: (FakeEngine(), object()),
    )
    monkeypatch.setattr(main_module, "SemanticaAdapter", lambda *args: object())
    monkeypatch.setattr(main_module, "OkxPublicMarketClient", FakeOkx)
    monkeypatch.setattr(main_module, "FeishuWebhookClient", FakeFeishu)
    monkeypatch.setattr(
        main_module,
        "ObservationScheduler",
        lambda *args: (_ for _ in ()).throw(RuntimeError("scheduler build failed")),
    )

    with pytest.raises(RuntimeError, match="feishu close failed"):
        await main_module._build_runtime_dependencies(
            Settings(
                cursor_secret=_TEST_CURSOR_SECRET,
                database_url="postgresql+asyncpg://unused/whysignal",
                feishu_webhook_url=(
                    "https://open.feishu.cn/open-apis/bot/v2/hook/fixed-token"
                ),
            )
        )

    assert closed == ["feishu", "okx", "engine"]
