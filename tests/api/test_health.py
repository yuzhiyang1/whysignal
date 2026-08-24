from fastapi.testclient import TestClient

from whysignal.main import create_app


def test_health_reports_safe_demo_runtime_state() -> None:
    """健康检查公开稳定运行状态，但不会公开任何配置值或密钥。"""
    client = TestClient(create_app())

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
