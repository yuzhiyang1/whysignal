import pytest

from whysignal.persistence.migration import resolve_database_url


def test_test_database_url_has_highest_priority() -> None:
    """显式测试库 URL 必须覆盖正式配置和 ini 默认值。"""
    result = resolve_database_url(
        {
            "WHYSIGNAL_TEST_DATABASE_URL": "postgresql+asyncpg://test-db",
            "DATABASE_URL": "postgresql+asyncpg://production-db",
        },
        "postgresql+asyncpg://ini-default",
    )

    assert result == "postgresql+asyncpg://test-db"


def test_production_database_url_overrides_ini_default() -> None:
    """没有测试覆盖时，部署必须迁移正式 DATABASE_URL。"""
    result = resolve_database_url(
        {"DATABASE_URL": "postgresql+asyncpg://production-db"},
        "postgresql+asyncpg://ini-default",
    )

    assert result == "postgresql+asyncpg://production-db"


@pytest.mark.parametrize(
    ("environment", "expected"),
    [
        (
            {
                "WHYSIGNAL_TEST_DATABASE_URL": "",
                "DATABASE_URL": "postgresql+asyncpg://production-db",
            },
            "postgresql+asyncpg://production-db",
        ),
        (
            {"WHYSIGNAL_TEST_DATABASE_URL": "  ", "DATABASE_URL": ""},
            "postgresql+asyncpg://ini-default",
        ),
    ],
)
def test_empty_environment_values_are_ignored(
    environment: dict[str, str],
    expected: str,
) -> None:
    """空值不能覆盖下一个有效迁移目标。"""
    assert resolve_database_url(environment, "postgresql+asyncpg://ini-default") == expected
