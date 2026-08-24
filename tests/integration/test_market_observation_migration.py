"""market_observations 从 0001 升级到 head 的真实 PostgreSQL 回归测试。"""

import json
import os
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from whysignal.persistence.market_observation_keys import build_market_observation_key
from whysignal.persistence.models import MarketObservationRecord
from whysignal.persistence.repositories import MarketObservationRepository

REPOSITORY_ROOT = Path(__file__).parents[2]


@pytest.mark.asyncio
async def test_upgrade_head_from_0001_adds_market_observation_key_and_numeric() -> None:
    """已处于 0001 的数据库执行 head 后必须获得新列和 NUMERIC 类型。"""
    database_url = _test_database_url()
    await _reset_database(database_url)
    _run_alembic(database_url, "upgrade", "20260824_0001")
    _run_alembic(database_url, "upgrade", "head")

    engine = create_async_engine(database_url)
    try:
        async with engine.connect() as connection:
            columns = (
                await connection.execute(
                    text(
                        "SELECT column_name, data_type "
                        "FROM information_schema.columns "
                        "WHERE table_name = 'market_observations' "
                        "AND column_name IN ('idempotency_key', 'numeric_value')"
                    )
                )
            ).all()
            revision = await connection.scalar(text("SELECT version_num FROM alembic_version"))
    finally:
        await engine.dispose()

    assert dict(columns) == {"idempotency_key": "character varying", "numeric_value": "numeric"}
    assert revision == "20260824_0002"
    assert "20260824_0002 (head)" in _alembic_current(database_url)


@pytest.mark.asyncio
async def test_fresh_upgrade_head_installs_0002_market_observation_structure() -> None:
    """空库直接 upgrade head 必须完整安装 0001 与 0002 的最终结构。"""
    database_url = _test_database_url()
    await _reset_database(database_url)
    _run_alembic(database_url, "upgrade", "head")

    engine = create_async_engine(database_url)
    try:
        async with engine.connect() as connection:
            revision = await connection.scalar(text("SELECT version_num FROM alembic_version"))
            numeric_type = await connection.scalar(
                text(
                    "SELECT data_type FROM information_schema.columns "
                    "WHERE table_name = 'market_observations' AND column_name = 'numeric_value'"
                )
            )
            key_column = await connection.scalar(
                text(
                    "SELECT is_nullable FROM information_schema.columns "
                    "WHERE table_name = 'market_observations' AND column_name = 'idempotency_key'"
                )
            )
    finally:
        await engine.dispose()

    assert revision == "20260824_0002"
    assert numeric_type == "numeric"
    assert key_column == "NO"
    assert "20260824_0002 (head)" in _alembic_current(database_url)


@pytest.mark.asyncio
async def test_upgrade_from_0001_backfills_history_and_preserves_market_semantics() -> None:
    """旧普通/gap 数据升级后保留、回填，并支持 Decimal 与新 gap 幂等语义。"""
    database_url = _test_database_url()
    ordinary_id = uuid4()
    gap_id = uuid4()
    legacy_gap_id = uuid4()
    ordinary_at = datetime(2026, 8, 24, 2, 0, tzinfo=UTC)
    gap_at = ordinary_at + timedelta(minutes=1)
    legacy_gap_at = ordinary_at + timedelta(minutes=2)
    await _reset_database(database_url)
    _run_alembic(database_url, "upgrade", "20260824_0001")
    await _insert_0001_history(
        database_url,
        ordinary_id=ordinary_id,
        gap_id=gap_id,
        legacy_gap_id=legacy_gap_id,
        ordinary_at=ordinary_at,
        gap_at=gap_at,
        legacy_gap_at=legacy_gap_at,
    )

    _run_alembic(database_url, "upgrade", "head")

    engine = create_async_engine(database_url)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with session_factory() as session:
            records = {
                record.id: record
                for record in (
                    await session.scalars(
                        select(MarketObservationRecord).where(
                            MarketObservationRecord.id.in_([ordinary_id, gap_id, legacy_gap_id])
                        )
                    )
                )
            }
            repository = MarketObservationRepository(session)
            same_gap = await repository.get_or_create(
                source="OKX",
                instrument="BTC-USDT-SWAP",
                observed_at=gap_at,
                kind="COLLECTION_GAP",
                snapshot={"category": "OKX_EMPTY_DATA", "endpoint": "/api/v5/market/ticker"},
            )
            different_gap = await repository.get_or_create(
                source="OKX",
                instrument="BTC-USDT-SWAP",
                observed_at=gap_at,
                kind="COLLECTION_GAP",
                snapshot={"category": "OKX_INVALID_JSON", "endpoint": "/api/v5/market/ticker"},
            )
            new_observation = await repository.get_or_create(
                source="OKX",
                instrument="BTC-USDT-SWAP",
                observed_at=ordinary_at + timedelta(minutes=3),
                kind="PRICE",
                numeric_value=Decimal("100.000000000000000001"),
                unit="USDT",
            )
            await session.commit()
    finally:
        await engine.dispose()

    ordinary = records[ordinary_id]
    historical_gap = records[gap_id]
    legacy_gap = records[legacy_gap_id]
    assert ordinary.numeric_value == Decimal("123.45")
    assert isinstance(ordinary.numeric_value, Decimal)
    assert (
        ordinary.idempotency_key
        == build_market_observation_key(
            source="OKX",
            instrument="BTC-USDT-SWAP",
            observed_at=ordinary_at,
            kind="PRICE",
            snapshot=ordinary.snapshot,
        ).key
    )
    assert (
        historical_gap.idempotency_key
        == build_market_observation_key(
            source="OKX",
            instrument="BTC-USDT-SWAP",
            observed_at=gap_at,
            kind="COLLECTION_GAP",
            snapshot=historical_gap.snapshot,
        ).key
    )
    assert legacy_gap.snapshot["migration_compatibility"] == {
        "market_observation_idempotency": "legacy_missing_category_and_endpoint"
    }
    assert same_gap.id == gap_id
    assert different_gap.id != gap_id
    assert new_observation.numeric_value == Decimal("100.000000000000000001")
    assert "20260824_0002 (head)" in _alembic_current(database_url)


async def _insert_0001_history(
    database_url: str,
    *,
    ordinary_id: UUID,
    gap_id: UUID,
    legacy_gap_id: UUID,
    ordinary_at: datetime,
    gap_at: datetime,
    legacy_gap_at: datetime,
) -> None:
    """仅按 0001 的旧列结构插入升级前普通 observation 与两类 gap。"""
    engine = create_async_engine(database_url)
    rows = (
        {
            "id": ordinary_id,
            "observed_at": ordinary_at,
            "kind": "PRICE",
            "numeric_value": 123.45,
            "unit": "USDT",
            "snapshot": {"legacy": "ordinary"},
        },
        {
            "id": gap_id,
            "observed_at": gap_at,
            "kind": "COLLECTION_GAP",
            "numeric_value": None,
            "unit": None,
            "snapshot": {"category": "OKX_EMPTY_DATA", "endpoint": "/api/v5/market/ticker"},
        },
        {
            "id": legacy_gap_id,
            "observed_at": legacy_gap_at,
            "kind": "COLLECTION_GAP",
            "numeric_value": None,
            "unit": None,
            "snapshot": {"reason": "0001 未记录 category 或 endpoint"},
        },
    )
    try:
        async with engine.begin() as connection:
            for row in rows:
                await connection.execute(
                    text(
                        "INSERT INTO market_observations "
                        "(id, source, instrument, observed_at, kind, numeric_value, "
                        "unit, snapshot) "
                        "VALUES (:id, 'OKX', 'BTC-USDT-SWAP', :observed_at, :kind, "
                        ":numeric_value, :unit, CAST(:snapshot AS jsonb))"
                    ),
                    {**row, "snapshot": json.dumps(row["snapshot"], ensure_ascii=False)},
                )
    finally:
        await engine.dispose()


def _test_database_url() -> str:
    """仅接受显式、隔离的 WhySignal 测试库 URL。"""
    database_url = os.environ.get("WHYSIGNAL_TEST_DATABASE_URL", "").strip()
    if not database_url:
        pytest.skip("需要 WHYSIGNAL_TEST_DATABASE_URL 执行 PostgreSQL 迁移测试")
    if "whysignal_test" not in database_url:
        pytest.fail("迁移测试只允许 whysignal_test 隔离数据库")
    return database_url


def _run_alembic(database_url: str, command: str, revision: str) -> None:
    """以当前测试库 URL 执行一次 Alembic 迁移命令。"""
    environment = {**os.environ, "WHYSIGNAL_TEST_DATABASE_URL": database_url}
    subprocess.run(
        [sys.executable, "-m", "alembic", command, revision],
        cwd=REPOSITORY_ROOT,
        env=environment,
        check=True,
        capture_output=True,
        text=True,
    )


def _alembic_current(database_url: str) -> str:
    """读取迁移版本，确保命令层面的 current 与数据断言一致。"""
    environment = {**os.environ, "WHYSIGNAL_TEST_DATABASE_URL": database_url}
    result = subprocess.run(
        [sys.executable, "-m", "alembic", "current"],
        cwd=REPOSITORY_ROOT,
        env=environment,
        check=True,
        capture_output=True,
        text=True,
    )
    return result.stdout + result.stderr


async def _reset_database(database_url: str) -> None:
    """仅清空显式测试库的 public schema，令每条迁移路径可重复运行。"""
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(text("DROP SCHEMA public CASCADE"))
            await connection.execute(text("CREATE SCHEMA public"))
    finally:
        await engine.dispose()
