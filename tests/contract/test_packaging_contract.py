from pathlib import Path

import yaml

from whysignal.persistence.migration import resolve_database_url

_ROOT = Path(__file__).parents[2]


def test_compose_runtime_never_injects_test_database_url() -> None:
    """长驻 API 与启动迁移只能解析同一个正式 DATABASE_URL。"""
    compose = yaml.safe_load((_ROOT / "compose.yaml").read_text(encoding="utf-8"))
    api_environment = compose["services"]["api"]["environment"]
    assert "WHYSIGNAL_TEST_DATABASE_URL" not in api_environment

    runtime_url = api_environment["DATABASE_URL"]
    assert resolve_database_url({"DATABASE_URL": runtime_url}, "unused") == runtime_url
    dockerfile = (_ROOT / "Dockerfile").read_text(encoding="utf-8")
    assert "uv run alembic upgrade head" in dockerfile
    assert "uv run uvicorn whysignal.main:app" in dockerfile
    assert "\nENTRYPOINT " not in dockerfile

    workflow = yaml.safe_load(
        (_ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    )
    job = workflow["jobs"]["test"]
    assert "WHYSIGNAL_TEST_DATABASE_URL" not in job.get("env", {})
    assert job["services"]["postgres"]["env"]["POSTGRES_DB"] == "whysignal_test"
    test_steps = {
        step["run"]: step.get("env", {})
        for step in job["steps"]
        if "run" in step
    }
    test_url = (
        "postgresql+asyncpg://postgres:postgres-ci-only@127.0.0.1:55432/"
        "whysignal_test"
    )
    assert test_steps["uv run alembic upgrade head"][
        "WHYSIGNAL_TEST_DATABASE_URL"
    ] == test_url
    assert test_steps[
        "uv run pytest --cov=whysignal --cov-report=term-missing"
    ]["WHYSIGNAL_TEST_DATABASE_URL"] == test_url


def test_readme_replays_before_starting_long_lived_api_and_web() -> None:
    """五分钟演示必须先导入，再创建持有 Semantica adapter 的长驻进程。"""
    readme = (_ROOT / "README.md").read_text(encoding="utf-8")
    postgres_command = (
        "docker compose --env-file .compose.env up -d --wait postgres"
    )
    replay_command = (
        "docker compose --env-file .compose.env run --rm --no-deps api sh -c "
        '"uv run alembic upgrade head && uv run python -m whysignal.main replay-demo"'
    )
    api_command = (
        "docker compose --env-file .compose.env up -d --wait api web"
    )
    assert readme.index(postgres_command) < readme.index(replay_command)
    assert readme.index(replay_command) < readme.index(api_command)
    assert "exec api uv run python -m whysignal.main replay-demo" not in readme
    assert "$evidence = Invoke-RestMethod" in readme
    assert "外部运行 `replay-demo` 后必须重启 API" in readme


def test_compose_supports_arbitrary_non_root_host_uid_for_semantica_writes() -> None:
    """仅放宽容器数据父目录，确保 SQLite 可创建 WAL/SHM 且不开放整个应用。"""
    compose = yaml.safe_load((_ROOT / "compose.yaml").read_text(encoding="utf-8"))
    api = compose["services"]["api"]
    assert api["user"] == "${HOST_UID:-1000}:${HOST_GID:-1000}"
    mounts = {(item["source"], item["target"]) for item in api["volumes"]}
    assert mounts == {
        (
            "./data/semantica/provenance.db",
            "/app/data/semantica/provenance.db",
        ),
        (
            "./data/semantica/agent_state",
            "/app/data/semantica/agent_state",
        ),
    }

    dockerfile = (_ROOT / "Dockerfile").read_text(encoding="utf-8")
    assert "chmod 0777 /app/data/semantica" in dockerfile
    assert "chmod -R 0777 /app" not in dockerfile

    readme = (_ROOT / "README.md").read_text(encoding="utf-8")
    assert "export HOST_UID=$(id -u)" in readme
    assert "export HOST_GID=$(id -g)" in readme


def test_readme_uses_compose_env_for_feishu_and_dotenv_for_local_runtime() -> None:
    """Compose 插值和本地 BaseSettings 的配置文件口径不得混用。"""
    readme = (_ROOT / "README.md").read_text(encoding="utf-8")
    section = readme.split("## 可选飞书通知", maxsplit=1)[1].split(
        "## API", maxsplit=1
    )[0]
    assert "Compose 请在 `.compose.env` 中设置" in section
    assert "本地非 Docker 运行请在 `.env` 中设置" in section
    assert "`--env-file .compose.env` 只负责 Compose 变量插值" in readme
