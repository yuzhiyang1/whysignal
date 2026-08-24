"""WhySignal 的异步 PostgreSQL Alembic 环境。"""

import asyncio
import os
from logging.config import fileConfig

from alembic import context
from sqlalchemy import pool
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import async_engine_from_config

import whysignal.persistence.models  # noqa: F401 载入全部声明式映射
from whysignal.persistence.base import Base
from whysignal.persistence.migration import resolve_database_url

config = context.config
if config.config_file_name is not None:
    fileConfig(config.config_file_name)

# 测试覆盖、正式环境与 ini 默认值按固定优先级解析，凭证不写入仓库。
database_url = resolve_database_url(os.environ, config.get_main_option("sqlalchemy.url"))
config.set_main_option("sqlalchemy.url", database_url.replace("%", "%%"))

target_metadata = Base.metadata


def run_migrations_offline() -> None:
    """无需建立连接，按 PostgreSQL 方言生成可审查 SQL。"""
    context.configure(
        url=config.get_main_option("sqlalchemy.url"),
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        compare_type=True,
    )
    with context.begin_transaction():
        context.run_migrations()


def do_run_migrations(connection: Connection) -> None:
    """在已建立的同步桥接连接上执行迁移。"""
    context.configure(connection=connection, target_metadata=target_metadata, compare_type=True)
    with context.begin_transaction():
        context.run_migrations()


async def run_migrations_online() -> None:
    """建立异步引擎并执行在线迁移。"""
    connectable = async_engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )
    async with connectable.connect() as connection:
        await connection.run_sync(do_run_migrations)
    await connectable.dispose()


if context.is_offline_mode():
    run_migrations_offline()
else:
    asyncio.run(run_migrations_online())
