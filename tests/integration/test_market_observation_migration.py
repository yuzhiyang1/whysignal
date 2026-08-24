"""market_observations 从 0001 升级到 head 的真实 PostgreSQL 回归测试。"""

import json
import os
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from whysignal.persistence.market_observation_keys import build_market_observation_key
from whysignal.persistence.models import MarketObservationRecord
from whysignal.persistence.repositories import MarketObservationRepository


@pytest.mark.asyncio
async def test_0008_backfills_due_time_and_installs_recoverable_evidence_outbox() -> None:
    """0008 必须保留旧信号，并为事后证据提供不可变 payload 与 fencing 列。"""
    database_url = _test_database_url()
    await _reset_database(database_url)
    _run_alembic(database_url, "upgrade", "20260824_0007")
    signal_id = uuid4()
    window_end = datetime(2026, 8, 24, 1, 0, tzinfo=UTC)
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO signals "
                    "(id, idempotency_key, instrument, rule_version, window_start, "
                    "window_end, status, summary, score, snapshot) VALUES "
                    "(:id, :key, 'BTC-USDT-SWAP', 'v1', :window_start, :window_end, "
                    "'NOTIFIED', 'legacy signal', 0.5, CAST('{}' AS jsonb))"
                ),
                {
                    "id": signal_id,
                    "key": "8" * 64,
                    "window_start": window_end - timedelta(minutes=30),
                    "window_end": window_end,
                },
            )
    finally:
        await engine.dispose()

    _run_alembic(database_url, "upgrade", "head")
    engine = create_async_engine(database_url)
    try:
        async with engine.connect() as connection:
            due_at = await connection.scalar(
                text("SELECT evaluation_due_at FROM signals WHERE id = :id"),
                {"id": signal_id},
            )
            columns = {
                row.column_name: (row.data_type, row.is_nullable)
                for row in await connection.execute(
                    text(
                        "SELECT column_name, data_type, is_nullable "
                        "FROM information_schema.columns "
                        "WHERE table_name = 'post_decision_evidence_outbox'"
                    )
                )
            }
            indexes = set(
                await connection.scalars(
                    text(
                        "SELECT indexname FROM pg_indexes "
                        "WHERE tablename = 'post_decision_evidence_outbox'"
                    )
                )
            )
    finally:
        await engine.dispose()

    assert due_at == window_end + timedelta(minutes=25)
    assert columns["payload"] == ("jsonb", "NO")
    assert columns["lease_epoch"] == ("bigint", "NO")
    assert columns["evidence_ref"] == ("jsonb", "YES")
    assert "ix_post_decision_outbox_pending" in indexes


@pytest.mark.asyncio
async def test_upgrade_from_0006_quarantines_pending_and_adds_retry_queue() -> None:
    """0007 将遗留 PENDING 保守转 UNKNOWN，并安装有限重试所需列与索引。"""
    database_url = _test_database_url()
    await _reset_database(database_url)
    _run_alembic(database_url, "upgrade", "20260824_0006")
    signal_id = uuid4()
    attempt_id = uuid4()
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO signals "
                    "(id, idempotency_key, instrument, rule_version, window_start, "
                    "window_end, status, summary, score, snapshot) VALUES "
                    "(:id, :key, 'BTC-USDT-SWAP', 'v1', :started, :ended, "
                    "'NOTIFIED', 'legacy pending', 0.5, CAST('{}' AS jsonb))"
                ),
                {
                    "id": signal_id,
                    "key": "7" * 64,
                    "started": datetime(2026, 8, 24, tzinfo=UTC),
                    "ended": datetime(2026, 8, 24, 0, 5, tzinfo=UTC),
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO notification_attempts "
                    "(id, signal_id, channel, status, idempotency_key, response_snapshot) "
                    "VALUES (:id, :signal_id, 'FEISHU', 'PENDING', :key, CAST('{}' AS jsonb))"
                ),
                {"id": attempt_id, "signal_id": signal_id, "key": "legacy-pending"},
            )
    finally:
        await engine.dispose()

    _run_alembic(database_url, "upgrade", "head")
    engine = create_async_engine(database_url)
    try:
        async with engine.connect() as connection:
            row = (
                await connection.execute(
                    text(
                        "SELECT status, attempt_count, next_attempt_at "
                        "FROM notification_attempts WHERE id = :id"
                    ),
                    {"id": attempt_id},
                )
            ).one()
            indexes = set(
                await connection.scalars(
                    text(
                        "SELECT indexname FROM pg_indexes "
                        "WHERE tablename = 'notification_attempts'"
                    )
                )
            )
    finally:
        await engine.dispose()

    assert row.status == "UNKNOWN"
    assert row.attempt_count == 1
    assert row.next_attempt_at is None
    assert "ix_notification_due_failed" in indexes
    assert "uq_notification_delivery_barrier" in indexes

REPOSITORY_ROOT = Path(__file__).parents[2]


@pytest.mark.asyncio
async def test_upgrade_from_0005_adds_fencing_and_durable_context_phase() -> None:
    """0005 升级后必须获得单调 fencing token 与独立 Context 快照阶段。"""
    database_url = _test_database_url()
    await _reset_database(database_url)
    _run_alembic(database_url, "upgrade", "20260824_0005")
    signal_id = uuid4()
    attempt_id = uuid4()
    legacy_request = {"candidate_key": "a" * 64, "evidence_package": ["legacy"]}
    legacy_plan = {"version": 1, "entries": [{"kind": "legacy-context"}]}
    seed_engine = create_async_engine(database_url)
    try:
        async with seed_engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO signals "
                    "(id, idempotency_key, instrument, rule_version, window_start, "
                    "window_end, status, summary, score, snapshot) VALUES "
                    "(:id, :key, 'BTC-USDT-SWAP', 'v1', :started, :ended, "
                    "'INVESTIGATING', 'legacy', 0.5, CAST(:snapshot AS jsonb))"
                ),
                {
                    "id": signal_id,
                    "key": "a" * 64,
                    "started": datetime(2026, 8, 24, tzinfo=UTC),
                    "ended": datetime(2026, 8, 24, 0, 5, tzinfo=UTC),
                    "snapshot": json.dumps({}),
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO investigation_attempts "
                    "(id, signal_id, attempt_key, phase, request_snapshot, "
                    "evidence_plan) VALUES "
                    "(:id, :signal_id, :key, 'PREPARED', "
                    "CAST(:request AS jsonb), CAST(:plan AS jsonb))"
                ),
                {
                    "id": attempt_id,
                    "signal_id": signal_id,
                    "key": "a" * 64,
                    "request": json.dumps(legacy_request),
                    "plan": json.dumps(legacy_plan),
                },
            )
    finally:
        await seed_engine.dispose()
    _run_alembic(database_url, "upgrade", "head")

    engine = create_async_engine(database_url)
    try:
        async with engine.connect() as connection:
            columns = {
                row.column_name: (row.data_type, row.is_nullable, row.column_default)
                for row in (
                    await connection.execute(
                        text(
                            "SELECT column_name, data_type, is_nullable, column_default "
                            "FROM information_schema.columns "
                            "WHERE table_name = 'investigation_attempts' "
                            "AND column_name IN "
                            "('lease_epoch', 'context_snapshot', 'model_request_snapshot')"
                        )
                    )
                )
            }
            phase_check = await connection.scalar(
                text(
                    "SELECT pg_get_constraintdef(oid) FROM pg_constraint "
                    "WHERE conname = 'ck_investigation_attempts_phase'"
                )
            )
            revision = await connection.scalar(
                text("SELECT version_num FROM alembic_version")
            )
            upgraded_attempt = (
                await connection.execute(
                    text(
                        "SELECT phase, lease_epoch, context_snapshot, "
                        "model_request_snapshot FROM investigation_attempts "
                        "WHERE id = :attempt_id"
                    ),
                    {"attempt_id": attempt_id},
                )
            ).one()
    finally:
        await engine.dispose()

    assert revision == "20260824_0008"
    assert columns["lease_epoch"] == ("bigint", "NO", "0")
    assert columns["context_snapshot"][:2] == ("jsonb", "YES")
    assert columns["model_request_snapshot"][:2] == ("jsonb", "YES")
    assert phase_check is not None and "CONTEXT_READY" in phase_check
    assert upgraded_attempt.phase == "CONTEXT_READY"
    assert upgraded_attempt.lease_epoch == 0
    assert upgraded_attempt.context_snapshot == {"version": 1, "entries": []}
    assert upgraded_attempt.model_request_snapshot == legacy_request


@pytest.mark.asyncio
async def test_upgrade_from_0004_adds_recoverable_investigation_attempt_outbox() -> None:
    """0004 升级 head 后必须获得 lease、phase、模型结果和决策 outbox 列。"""
    database_url = _test_database_url()
    await _reset_database(database_url)
    _run_alembic(database_url, "upgrade", "20260824_0004")
    _run_alembic(database_url, "upgrade", "head")

    engine = create_async_engine(database_url)
    try:
        async with engine.connect() as connection:
            columns = {
                row.column_name: (row.data_type, row.is_nullable)
                for row in (
                    await connection.execute(
                        text(
                            "SELECT column_name, data_type, is_nullable "
                            "FROM information_schema.columns "
                            "WHERE table_name = 'investigation_attempts'"
                        )
                    )
                )
            }
            revision = await connection.scalar(
                text("SELECT version_num FROM alembic_version")
            )
    finally:
        await engine.dispose()

    assert revision == "20260824_0008"
    assert columns["signal_id"] == ("uuid", "NO")
    assert columns["phase"] == ("character varying", "NO")
    assert columns["request_snapshot"] == ("jsonb", "NO")
    assert columns["evidence_plan"] == ("jsonb", "NO")
    assert columns["validated_result"] == ("jsonb", "YES")
    assert columns["decision_payload"] == ("jsonb", "YES")
    assert columns["decision_ref"] == ("jsonb", "YES")
    assert columns["lease_owner"] == ("character varying", "YES")
    assert columns["lease_expires_at"] == ("timestamp with time zone", "YES")


@pytest.mark.asyncio
async def test_0002_backfill_is_frozen_to_published_b423_semantics() -> None:
    """0002 必须永久使用 b423 发布时的 legacy endpoint 占位符。"""
    database_url = _test_database_url()
    gap_id = uuid4()
    observed_at = datetime(2026, 8, 24, 1, 59, tzinfo=UTC)
    await _reset_database(database_url)
    _run_alembic(database_url, "upgrade", "20260824_0001")
    await _insert_0001_gap_without_endpoint(
        database_url,
        gap_id=gap_id,
        observed_at=observed_at,
        category="STALE_DATA",
    )

    _run_alembic(database_url, "upgrade", "20260824_0002")

    engine = create_async_engine(database_url)
    try:
        async with engine.connect() as connection:
            row = (
                await connection.execute(
                    text(
                        "SELECT idempotency_key, snapshot FROM market_observations "
                        "WHERE id = :gap_id"
                    ),
                    {"gap_id": gap_id},
                )
            ).one()
    finally:
        await engine.dispose()

    # 这里故意不调用运行时 helper；常量和拼接顺序来自已发布的 b42348b。
    expected_key = sha256(
        "|".join(
            (
                "OKX",
                "BTC-USDT-SWAP",
                observed_at.isoformat(),
                "COLLECTION_GAP",
                "STALE_DATA",
                "__legacy_missing_endpoint__",
            )
        ).encode("utf-8")
    ).hexdigest()
    assert row.idempotency_key == expected_key
    assert row.snapshot["migration_compatibility"] == {
        "market_observation_idempotency": "legacy_missing_endpoint"
    }


@pytest.mark.asyncio
async def test_upgrade_from_published_0002_normalizes_endpoint_and_preserves_gap_uuid() -> None:
    """旧 0002 的本地 gap 升级后必须改用当前 key，合法重试仍返回原 UUID。"""
    database_url = _test_database_url()
    gap_id = uuid4()
    observed_at = datetime(2026, 8, 24, 2, 0, tzinfo=UTC)
    await _reset_database(database_url)
    _run_alembic(database_url, "upgrade", "20260824_0001")
    await _insert_0001_gap_without_endpoint(
        database_url,
        gap_id=gap_id,
        observed_at=observed_at,
        category="STALE_DATA",
    )
    # 显式停在 0002，并由上一契约测试保证这里就是 b423 发布时的真实旧语义。
    _run_alembic(database_url, "upgrade", "20260824_0002")

    _run_alembic(database_url, "upgrade", "head")

    engine = create_async_engine(database_url)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with session_factory() as session:
            migrated = await session.get(MarketObservationRecord, gap_id)
            assert migrated is not None
            duplicate = await MarketObservationRepository(session).get_or_create(
                source="OKX",
                instrument="BTC-USDT-SWAP",
                observed_at=observed_at,
                kind="COLLECTION_GAP",
                snapshot=migrated.snapshot,
            )
            await session.commit()
            row_count = await session.scalar(
                select(func.count())
                .select_from(MarketObservationRecord)
                .where(
                    MarketObservationRecord.source == "OKX",
                    MarketObservationRecord.instrument == "BTC-USDT-SWAP",
                    MarketObservationRecord.observed_at == observed_at,
                    MarketObservationRecord.kind == "COLLECTION_GAP",
                )
            )
            revision = await session.scalar(text("SELECT version_num FROM alembic_version"))
    finally:
        await engine.dispose()

    assert migrated.snapshot["endpoint"] == "NOT_APPLICABLE"
    assert migrated.idempotency_key == build_market_observation_key(
        source="OKX",
        instrument="BTC-USDT-SWAP",
        observed_at=observed_at,
        kind="COLLECTION_GAP",
        snapshot=migrated.snapshot,
    ).key
    assert duplicate.id == gap_id
    assert row_count == 1
    assert revision == "20260824_0008"
    assert "20260824_0008 (head)" in _alembic_current(database_url)


@pytest.mark.asyncio
async def test_0003_fails_clearly_when_endpoint_normalization_would_merge_rows() -> None:
    """规范化后若两个旧 gap 同 key，迁移必须明确失败且不能静默删行。"""
    database_url = _test_database_url()
    legacy_gap_id = uuid4()
    observed_at = datetime(2026, 8, 24, 2, 1, tzinfo=UTC)
    await _reset_database(database_url)
    _run_alembic(database_url, "upgrade", "20260824_0001")
    await _insert_0001_gap_without_endpoint(
        database_url,
        gap_id=legacy_gap_id,
        observed_at=observed_at,
        category="STALE_DATA",
    )
    _run_alembic(database_url, "upgrade", "20260824_0002")

    explicit_gap_id = uuid4()
    await _insert_0002_explicit_gap(
        database_url,
        gap_id=explicit_gap_id,
        observed_at=observed_at,
        category="STALE_DATA",
        endpoint="NOT_APPLICABLE",
    )
    assert explicit_gap_id != legacy_gap_id

    result = _run_alembic_result(database_url, "upgrade", "head")

    assert result.returncode != 0
    output = result.stdout + result.stderr
    assert "0003 market observation idempotency conflict" in output

    verification_engine = create_async_engine(database_url)
    try:
        async with verification_engine.connect() as connection:
            row_count = await connection.scalar(
                text(
                    "SELECT count(*) FROM market_observations "
                    "WHERE observed_at = :observed_at AND kind = 'COLLECTION_GAP'"
                ),
                {"observed_at": observed_at},
            )
            revision = await connection.scalar(text("SELECT version_num FROM alembic_version"))
    finally:
        await verification_engine.dispose()

    assert row_count == 2
    assert revision == "20260824_0002"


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
                        "AND column_name IN "
                        "('idempotency_key', 'numeric_value', 'collection_slot_at')"
                    )
                )
            ).all()
            revision = await connection.scalar(text("SELECT version_num FROM alembic_version"))
    finally:
        await engine.dispose()

    assert dict(columns) == {
        "collection_slot_at": "timestamp with time zone",
        "idempotency_key": "character varying",
        "numeric_value": "numeric",
    }
    assert revision == "20260824_0008"
    assert "20260824_0008 (head)" in _alembic_current(database_url)


@pytest.mark.asyncio
async def test_fresh_upgrade_head_installs_current_market_observation_structure() -> None:
    """空库 head 必须包含冻结 0002、规范化 0003 与不可空采集槽 0004。"""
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
            slot_column = await connection.scalar(
                text(
                    "SELECT is_nullable FROM information_schema.columns "
                    "WHERE table_name = 'market_observations' "
                    "AND column_name = 'collection_slot_at'"
                )
            )
            slot_index = await connection.scalar(
                text(
                    "SELECT indexname FROM pg_indexes "
                    "WHERE tablename = 'market_observations' "
                    "AND indexname = "
                    "'ix_market_observations_instrument_collection_slot'"
                )
            )
    finally:
        await engine.dispose()

    assert revision == "20260824_0008"
    assert numeric_type == "numeric"
    assert key_column == "NO"
    assert slot_column == "NO"
    assert slot_index == "ix_market_observations_instrument_collection_slot"
    assert "20260824_0008 (head)" in _alembic_current(database_url)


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
    assert ordinary.collection_slot_at == ordinary_at
    assert historical_gap.collection_slot_at == gap_at
    assert legacy_gap.collection_slot_at == legacy_gap_at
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
    assert legacy_gap.snapshot["endpoint"] == "NOT_APPLICABLE"
    assert legacy_gap.idempotency_key == build_market_observation_key(
        source="OKX",
        instrument="BTC-USDT-SWAP",
        observed_at=legacy_gap_at,
        kind="COLLECTION_GAP",
        snapshot=legacy_gap.snapshot,
    ).key
    assert same_gap.id == gap_id
    assert different_gap.id != gap_id
    assert new_observation.numeric_value == Decimal("100.000000000000000001")
    assert "20260824_0008 (head)" in _alembic_current(database_url)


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


async def _insert_0001_gap_without_endpoint(
    database_url: str,
    *,
    gap_id: UUID,
    observed_at: datetime,
    category: str,
) -> None:
    """按 0001 结构插入一个有 category、无 endpoint 的本地采集 gap。"""
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO market_observations "
                    "(id, source, instrument, observed_at, kind, numeric_value, unit, snapshot) "
                    "VALUES (:id, 'OKX', 'BTC-USDT-SWAP', :observed_at, "
                    "'COLLECTION_GAP', NULL, NULL, CAST(:snapshot AS jsonb))"
                ),
                {
                    "id": gap_id,
                    "observed_at": observed_at,
                    "snapshot": json.dumps({"category": category, "reason": "local validation"}),
                },
            )
    finally:
        await engine.dispose()


async def _insert_0002_explicit_gap(
    database_url: str,
    *,
    gap_id: UUID,
    observed_at: datetime,
    category: str,
    endpoint: str,
) -> None:
    """按 0002 旧结构插入显式 endpoint gap，避免当前 ORM 引用未来迁移列。"""
    snapshot = {"category": category, "endpoint": endpoint}
    idempotency_key = build_market_observation_key(
        source="OKX",
        instrument="BTC-USDT-SWAP",
        observed_at=observed_at,
        kind="COLLECTION_GAP",
        snapshot=snapshot,
    ).key
    engine = create_async_engine(database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO market_observations "
                    "(id, source, instrument, observed_at, kind, idempotency_key, "
                    "numeric_value, unit, snapshot) VALUES "
                    "(:id, 'OKX', 'BTC-USDT-SWAP', :observed_at, 'COLLECTION_GAP', "
                    ":idempotency_key, NULL, NULL, CAST(:snapshot AS jsonb))"
                ),
                {
                    "id": gap_id,
                    "observed_at": observed_at,
                    "idempotency_key": idempotency_key,
                    "snapshot": json.dumps(snapshot),
                },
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


def _run_alembic_result(
    database_url: str, command: str, revision: str
) -> subprocess.CompletedProcess[str]:
    """执行预期失败的迁移，并把完整输出交给测试断言。"""
    environment = {**os.environ, "WHYSIGNAL_TEST_DATABASE_URL": database_url}
    return subprocess.run(
        [sys.executable, "-m", "alembic", command, revision],
        cwd=REPOSITORY_ROOT,
        env=environment,
        check=False,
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
