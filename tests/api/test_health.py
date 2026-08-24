import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from whysignal.config import Settings
from whysignal.main import create_app

_TEST_CURSOR_SECRET = "test-only-cursor-secret-with-at-least-32-bytes"


def test_health_reports_safe_demo_runtime_state() -> None:
    """健康检查公开稳定运行状态，但不会公开任何配置值或密钥。"""
    client = TestClient(create_app(Settings(cursor_secret=_TEST_CURSOR_SECRET)))

    response = client.get("/api/health")

    assert response.status_code == 200
    assert response.json() == {
        "status": "ok",
        "version": "0.1.0",
        "mode": "demo",
        "dependencies": {
            "database": "not_checked",
            "semantica": "not_checked",
        },
    }


def test_application_startup_requires_cursor_secret(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """生产入口可安全 import，但启动前必须显式提供高强度 CURSOR_SECRET。"""
    monkeypatch.delenv("CURSOR_SECRET", raising=False)
    application = create_app()

    with pytest.raises(ValidationError, match="cursor_secret"):
        with TestClient(application):
            pass
