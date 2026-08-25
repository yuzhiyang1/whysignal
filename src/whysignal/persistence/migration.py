"""Alembic 数据库目标的无副作用解析逻辑。"""

from collections.abc import Mapping


def resolve_database_url(environment: Mapping[str, str], ini_url: str) -> str:
    """按测试覆盖、正式环境、ini 默认值依次解析迁移目标。"""
    test_database_url = environment.get("WHYSIGNAL_TEST_DATABASE_URL")
    if test_database_url is not None and test_database_url.strip():
        return test_database_url.strip()
    production_database_url = environment.get("DATABASE_URL")
    if production_database_url is not None and production_database_url.strip():
        return production_database_url.strip()
    return ini_url
