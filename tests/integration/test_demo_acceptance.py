import asyncio
import json
import os
import subprocess
import sys
from collections.abc import AsyncIterator
from pathlib import Path
from uuid import UUID, uuid4

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import select, text
from sqlalchemy.engine import URL, make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from whysignal.api.dependencies import AppDependencies
from whysignal.config import Settings
from whysignal.evidence.post_decision import PostDecisionEvidenceService
from whysignal.evidence.semantica_adapter import SemanticaAdapter
from whysignal.main import create_app
from whysignal.persistence.models import (
    PostDecisionEvidenceOutboxRecord,
    SignalRecord,
    UserFeedbackRecord,
)

_CURSOR_SECRET = "acceptance-only-cursor-secret-with-at-least-32-bytes"


@pytest_asyncio.fixture
async def empty_migrated_database() -> AsyncIterator[str]:
    """从真实 PostgreSQL 空库执行全部迁移，并在验收结束后删除隔离库。"""
    configured_url = os.getenv("WHYSIGNAL_TEST_DATABASE_URL")
    if configured_url is None:
        pytest.skip("需要 WHYSIGNAL_TEST_DATABASE_URL 才能运行端到端验收")
    base_url = make_url(configured_url)
    if not (base_url.database or "").startswith("whysignal_test"):
        pytest.fail("端到端验收只允许从 whysignal_test 前缀的隔离库派生空库")
    if not (
        (base_url.host in {"127.0.0.1", "localhost"} and base_url.port == 55432)
        or (base_url.host == "postgres" and base_url.port == 5432)
    ):
        pytest.fail("端到端验收只允许连接本机 55432 或 Compose postgres:5432")

    database_name = f"whysignal_test_acceptance_{uuid4().hex[:12]}"
    database_url = base_url.set(database=database_name).render_as_string(
        hide_password=False
    )
    maintenance_url = _maintenance_url(base_url)
    maintenance_engine = create_async_engine(
        maintenance_url,
        isolation_level="AUTOCOMMIT",
    )
    try:
        async with maintenance_engine.connect() as connection:
            await connection.execute(text(f'CREATE DATABASE "{database_name}"'))
        await _run_alembic(database_url)
        engine = create_async_engine(database_url)
        try:
            async with engine.connect() as connection:
                table_count = await connection.scalar(
                    text(
                        "SELECT count(*) FROM information_schema.tables "
                        "WHERE table_schema = 'public' AND table_name != 'alembic_version'"
                    )
                )
                signal_count = await connection.scalar(
                    text("SELECT count(*) FROM signals")
                )
            assert table_count and table_count > 0
            assert signal_count == 0
        finally:
            await engine.dispose()
        yield database_url
    finally:
        async with maintenance_engine.connect() as connection:
            await connection.execute(
                text(f'DROP DATABASE IF EXISTS "{database_name}" WITH (FORCE)')
            )
        await maintenance_engine.dispose()


@pytest.mark.asyncio
async def test_readme_order_replays_before_long_lived_app_then_serves_lineage(
    empty_migrated_database: str,
    tmp_path: Path,
) -> None:
    """真实回放退出后再启动长驻 app，依据查询与反馈才可稳定工作。"""
    database_url = empty_migrated_database
    semantica_root = tmp_path / "semantica"
    # 负例故意先构造 adapter；外部进程随后写入的决策状态不会热加载。
    stale_evidence = SemanticaAdapter(
        semantica_root / "provenance.db",
        semantica_root / "agent_state",
    )
    completed = await _run_process(
        sys.executable,
        "-m",
        "whysignal.main",
        "replay-demo",
        environment=_demo_environment(database_url, semantica_root),
    )
    assert completed.returncode == 0, completed.stderr
    report = json.loads(completed.stdout)
    assert report["candidate_count"] == 1
    assert report["notification_count"] == 1
    assert report["notification_count_definition"] == "NOTIFIED_DECISION_COUNT"
    assert report["fake_provider_call_count"] == 1
    assert report["evaluated_outcome_count"] == 1

    engine = create_async_engine(database_url)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with session_factory() as session:
            signal = await session.scalar(select(SignalRecord))
        assert signal is not None
        # notification_count 表示调查曾产出 NOTIFIED；事后窗口到期后状态继续推进为 EVALUATED。
        assert signal.status == "EVALUATED"

        settings = Settings(
            cursor_secret=_CURSOR_SECRET,
            database_url=database_url,
            semantica_path=semantica_root,
        )
        stale_app = create_app(
            settings,
            dependencies=AppDependencies(
                session_factory=session_factory,
                evidence_port=stale_evidence,
            ),
        )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=stale_app),
            base_url="http://acceptance",
        ) as client:
            stale_lineage = await client.get(f"/api/signals/{signal.id}/evidence")
        assert stale_lineage.status_code == 409
        assert stale_lineage.json()["detail"]["code"] in {
            "EVIDENCE_INTEGRITY_FAILED",
            "EVIDENCE_UNAVAILABLE",
        }

        # README 的正确顺序在 replay 子进程退出后才构造长驻 adapter/app。
        restarted_evidence = SemanticaAdapter(
            semantica_root / "provenance.db",
            semantica_root / "agent_state",
        )
        app = create_app(
            settings,
            dependencies=AppDependencies(
                session_factory=session_factory,
                evidence_port=restarted_evidence,
            ),
        )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://acceptance",
        ) as client:
            signal_list = await client.get("/api/signals")
            detail = await client.get(f"/api/signals/{signal.id}")
            evidence = await client.get(f"/api/signals/{signal.id}/evidence")
            feedback = await client.post(
                f"/api/signals/{signal.id}/feedback",
                json={"feedback_type": "VALUABLE", "comment": "证据链清晰"},
            )
            evidence_after_feedback = await client.get(
                f"/api/signals/{signal.id}/evidence"
            )
            replay_first, replay_concurrent = await asyncio.gather(
                client.post("/api/replays", json={}),
                client.post("/api/replays", json={}),
            )

        assert signal_list.status_code == 200
        assert [item["status"] for item in signal_list.json()["items"]] == [
            "EVALUATED"
        ]
        assert detail.status_code == 200
        assert detail.json()["pending"] is False
        assert detail.json()["outcome"]["direction"] == "DOWN"
        assert detail.json()["outcome"]["evidence_status"] == "RECORDED"
        assert "counter_evidence" in detail.json()
        assert "unknowns" in detail.json()
        assert evidence.status_code == 200
        assert evidence.json()["integrity"]["valid"] is True
        assert {
            "Observation",
            "DerivedFeature",
            "RuleCondition",
            "SignalCandidate",
            "AgentDecision",
            "Outcome",
        }.issubset({item["kind"] for item in evidence.json()["references"]})
        assert feedback.status_code == 201
        assert feedback.json()["evidence_status"] == "RECORDED"
        assert feedback.json()["evidence_ref"].startswith("whysignal:userfeedback:")
        assert evidence_after_feedback.status_code == 200
        assert {item["kind"] for item in evidence_after_feedback.json()["root_refs"]} >= {
            "AgentDecision",
            "Outcome",
            "UserFeedback",
        }
        assert replay_first.status_code == replay_concurrent.status_code == 200
        assert replay_first.json() == replay_concurrent.json()
        assert replay_first.json()["fake_provider_call_count"] == 1
        assert replay_first.json()["evaluated_outcome_count"] == 1

        async with session_factory() as session:
            persisted_feedback = await session.scalar(select(UserFeedbackRecord))
        assert persisted_feedback is not None
        assert persisted_feedback.signal_id == signal.id

        # 反馈证据暂态失败时 API 只确认 PG 事实，不虚称 Semantica 已完成。
        failing_app = create_app(
            settings,
            dependencies=AppDependencies(
                session_factory=session_factory,
                evidence_port=FailOnceFeedbackEvidence(restarted_evidence),  # type: ignore[arg-type]
            ),
        )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=failing_app),
            base_url="http://acceptance",
        ) as client:
            pending_feedback = await client.post(
                f"/api/signals/{signal.id}/feedback",
                json={"feedback_type": "NOISE", "comment": "需要更多反向证据"},
            )
        assert pending_feedback.status_code == 201
        assert pending_feedback.json()["evidence_status"] == "PENDING"
        assert pending_feedback.json()["evidence_ref"] is None
        async with session_factory() as session:
            pending_outbox = await session.scalar(
                select(PostDecisionEvidenceOutboxRecord).where(
                    PostDecisionEvidenceOutboxRecord.aggregate_id
                    == UUID(pending_feedback.json()["id"])
                )
            )
        assert pending_outbox is not None and pending_outbox.status == "PENDING"

        # 再次重启 adapter 后由 worker 恢复 pending，且不重复 PG 反馈事实。
        second_restart = SemanticaAdapter(
            semantica_root / "provenance.db",
            semantica_root / "agent_state",
        )
        recovered = await PostDecisionEvidenceService(
            session_factory,
            second_restart,
        ).recover_pending()
        assert [item.status for item in recovered] == ["RECORDED"]
        restarted_app = create_app(
            settings,
            dependencies=AppDependencies(
                session_factory=session_factory,
                evidence_port=second_restart,
            ),
        )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=restarted_app),
            base_url="http://acceptance",
        ) as client:
            lineage_after_restart = await client.get(
                f"/api/signals/{signal.id}/evidence"
            )
        assert lineage_after_restart.status_code == 200
        assert {
            item["kind"] for item in lineage_after_restart.json()["root_refs"]
        } >= {"AgentDecision", "Outcome", "UserFeedback"}

        paths = {path.casefold() for path in restarted_app.openapi()["paths"]}
        forbidden_fragments = ("order", "trade", "withdraw")
        assert not any(
            fragment in path
            for path in paths
            for fragment in forbidden_fragments
        )
    finally:
        await engine.dispose()


class FailOnceFeedbackEvidence:
    """只在首次 UserFeedback Semantica 边界注入暂态故障。"""

    def __init__(self, delegate: SemanticaAdapter) -> None:
        self._delegate = delegate
        self._failed = False

    def __getattr__(self, name: str) -> object:
        """其余证据能力全部委托真实 adapter。"""
        return getattr(self._delegate, name)

    def record_feedback(self, *args: object, **kwargs: object) -> object:
        """首次失败，重启后的真实 adapter 可按稳定 ID 恢复。"""
        if not self._failed:
            self._failed = True
            raise OSError("temporary feedback evidence failure")
        return self._delegate.record_feedback(*args, **kwargs)  # type: ignore[arg-type]


async def _run_alembic(database_url: str) -> None:
    """通过真实 Alembic CLI 把刚创建的空库升级到 head。"""
    environment = os.environ.copy()
    environment["WHYSIGNAL_TEST_DATABASE_URL"] = database_url
    environment["PYTHONUTF8"] = "1"
    completed = await _run_process(
        sys.executable,
        "-m",
        "alembic",
        "upgrade",
        "head",
        environment=environment,
    )
    assert completed.returncode == 0, completed.stderr


async def _run_process(
    *command: str,
    environment: dict[str, str],
) -> subprocess.CompletedProcess[str]:
    """把阻塞型 CLI 放在线程中执行，避免卡住 pytest 事件循环。"""
    import asyncio

    return await asyncio.to_thread(
        subprocess.run,
        command,
        cwd=Path.cwd(),
        env=environment,
        check=False,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )


def _maintenance_url(base_url: URL) -> str:
    """复用测试连接身份，仅切到 PostgreSQL 维护库创建隔离数据库。"""
    return base_url.set(database="postgres").render_as_string(hide_password=False)


def _demo_environment(database_url: str, semantica_root: Path) -> dict[str, str]:
    """只向演示子进程传入必要配置，不带入任何 OKX 私有凭证。"""
    environment = os.environ.copy()
    environment.update(
        {
            "DATABASE_URL": database_url,
            "CURSOR_SECRET": _CURSOR_SECRET,
            "SEMANTICA_PATH": str(semantica_root),
            "MODE": "demo",
            "PYTHONUTF8": "1",
        }
    )
    for name in ("OKX_API_KEY", "OKX_SECRET_KEY", "OKX_PASSPHRASE"):
        environment.pop(name, None)
    return environment
