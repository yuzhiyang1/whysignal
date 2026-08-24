import json
import os
import subprocess
import sys
from collections.abc import AsyncIterator
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import select, text
from sqlalchemy.engine import URL, make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from whysignal.api.dependencies import AppDependencies
from whysignal.config import Settings
from whysignal.evidence.semantica_adapter import SemanticaAdapter
from whysignal.main import create_app
from whysignal.persistence.models import SignalRecord, UserFeedbackRecord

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

        assert signal_list.status_code == 200
        assert [item["status"] for item in signal_list.json()["items"]] == [
            "EVALUATED"
        ]
        assert detail.status_code == 200
        assert detail.json()["pending"] is False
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
        }.issubset({item["kind"] for item in evidence.json()["references"]})
        assert feedback.status_code == 201

        async with session_factory() as session:
            persisted_feedback = await session.scalar(select(UserFeedbackRecord))
        assert persisted_feedback is not None
        assert persisted_feedback.signal_id == signal.id

        # 再次重启 adapter 后仍通过同一 HTTP 契约读取完整 lineage。
        second_restart = SemanticaAdapter(
            semantica_root / "provenance.db",
            semantica_root / "agent_state",
        )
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
        assert lineage_after_restart.json() == evidence.json()

        paths = {path.casefold() for path in restarted_app.openapi()["paths"]}
        forbidden_fragments = ("order", "trade", "withdraw")
        assert not any(
            fragment in path
            for path in paths
            for fragment in forbidden_fragments
        )
    finally:
        await engine.dispose()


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
