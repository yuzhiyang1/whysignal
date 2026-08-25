import asyncio
import json
import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from uuid import UUID

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from whysignal.notifications.feishu_webhook import FeishuWebhookClient
from whysignal.notifications.models import NotificationReceipt, SignalNotificationCard
from whysignal.notifications.ports import NotificationDeliveryError
from whysignal.notifications.service import (
    NotificationPayloadConflict,
    NotificationService,
)
from whysignal.persistence.models import NotificationAttemptRecord, SignalRecord
from whysignal.signals.models import SignalStatus


@pytest_asyncio.fixture
async def session_factory() -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    """使用 55432 的真实隔离 PG 验证通知幂等事务。"""
    database_url = os.getenv("WHYSIGNAL_TEST_DATABASE_URL")
    if database_url is None:
        pytest.skip("需要 WHYSIGNAL_TEST_DATABASE_URL 才能运行通知测试")
    url = make_url(database_url)
    if url.port != 55432 or not (url.database or "").startswith("whysignal_test"):
        pytest.fail("通知测试只允许连接 55432 的 whysignal_test 隔离库")
    engine = create_async_engine(database_url)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        yield factory
    finally:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "TRUNCATE TABLE notification_attempts, evidence_refs, user_feedback, "
                    "signal_outcomes, signals, derived_features, market_observations "
                    "RESTART IDENTITY CASCADE"
                )
            )
        await engine.dispose()


@pytest.mark.asyncio
async def test_successful_delivery_is_sent_once_and_returned_idempotently(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """同一信号飞书成功一次后，后续调用不得再次触发外部 HTTP 边界。"""
    signal_id = await _seed_notified_signal(session_factory)
    webhook = RecordingWebhook()
    service = NotificationService(
        session_factory,
        webhook,
        web_base_url="https://whysignal.example",
    )

    first = await service.deliver(signal_id)
    retry = await service.deliver(signal_id)

    async with session_factory() as session:
        success_count = await session.scalar(
            select(func.count())
            .select_from(NotificationAttemptRecord)
            .where(NotificationAttemptRecord.status == "SUCCEEDED")
        )
    assert first.status == "SUCCEEDED"
    assert retry.status == "SUCCEEDED"
    assert retry.attempt_id == first.attempt_id
    assert len(webhook.cards) == 1
    assert success_count == 1
    assert webhook.cards[0].feedback_url == f"https://whysignal.example/signals/{signal_id}"
    assert webhook.cards[0].counter_evidence
    assert webhook.cards[0].validation_status == "UNVALIDATED_DEMO_DEFAULT"
    assert webhook.cards[0].validation_warning == "演示阈值，未经历史验证"
    assert webhook.cards[0].data_freshness_threshold_seconds == 15
    assert (
        webhook.cards[0].oldest_component_observed_at
        == datetime(2026, 8, 24, 10, 59, 50, tzinfo=UTC)
    )
    assert "不构成投资建议" in webhook.cards[0].disclaimer


@pytest.mark.asyncio
async def test_pending_attempt_is_committed_before_crossing_http_boundary(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """外发前必须提交 PENDING，进程崩溃后才能保守判定是否可能已发送。"""
    signal_id = await _seed_notified_signal(session_factory)
    webhook = PendingAwareWebhook(session_factory, signal_id)
    outcome = await NotificationService(
        session_factory,
        webhook,
        web_base_url="https://whysignal.example",
    ).deliver(signal_id)

    async with session_factory() as session:
        attempts = list(
            await session.scalars(
                select(NotificationAttemptRecord).where(
                    NotificationAttemptRecord.signal_id == signal_id
                )
            )
        )

    assert webhook.pending_was_committed is True
    assert outcome.status == "SUCCEEDED"
    assert len(attempts) == 1
    assert attempts[0].status == "SUCCEEDED"


class PendingAwareWebhook:
    """在 HTTP 边界内用独立连接确认预发送状态已经 durable。"""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        signal_id: UUID,
    ) -> None:
        self._session_factory = session_factory
        self._signal_id = signal_id
        self.pending_was_committed = False

    async def send(
        self, card: SignalNotificationCard, *, attempt_id: str
    ) -> NotificationReceipt:
        """读取已提交 attempt 后返回成功回执。"""
        del card
        async with self._session_factory() as session:
            attempt = await session.scalar(
                select(NotificationAttemptRecord).where(
                    NotificationAttemptRecord.signal_id == self._signal_id,
                    NotificationAttemptRecord.status == "PENDING",
                )
            )
        self.pending_was_committed = attempt is not None
        return NotificationReceipt(
            provider_message_id=f"om_{attempt_id}",
            delivered_at=datetime(2026, 8, 24, 11, 1, tzinfo=UTC),
            http_status=200,
        )


async def _seed_notified_signal(
    session_factory: async_sessionmaker[AsyncSession],
) -> UUID:
    """写入一个具备完整通知卡片快照的终态信号。"""
    as_of = datetime(2026, 8, 24, 11, 0, tzinfo=UTC)
    observed_at = as_of - timedelta(seconds=10)
    async with session_factory() as session:
        signal = SignalRecord(
            idempotency_key="1" * 64,
            instrument="BTC-USDT-SWAP",
            rule_version="short_crowding.v1",
            window_start=as_of - timedelta(minutes=30),
            window_end=as_of,
            status="NOTIFIED",
            summary="空头拥挤候选观察事件，不构成投资建议。",
            score=1.0,
            snapshot={
                "as_of": as_of.isoformat(),
                "validation_status": "UNVALIDATED_DEMO_DEFAULT",
                "rule_config": {
                    "validation_status": "UNVALIDATED_DEMO_DEFAULT",
                    "max_staleness_seconds": 15,
                },
                "feature": {
                    "latest_observed_at": observed_at.isoformat(),
                    "latest_snapshot_oldest_component_at": observed_at.isoformat(),
                },
                "investigation_result": {
                    "confirmed_facts": [
                        {
                            "claim": "OI 在窗口内上升。",
                            "evidence_refs": [f"whysignal:observation:{'1' * 64}"],
                        }
                    ],
                    "supporting_evidence": [
                        {
                            "claim": "资金费率连续为负。",
                            "evidence_refs": [f"whysignal:observation:{'2' * 64}"],
                        }
                    ],
                    "counter_evidence": [
                        {
                            "claim": "价格尚未明显变化。",
                            "evidence_refs": [f"whysignal:observation:{'3' * 64}"],
                        }
                    ],
                    "unknowns": ["外部事件影响未知"],
                    "explanation": "当前只形成值得观察的候选。",
                    "confidence": 0.75,
                    "next_conditions": ["继续观察 OI 与价格是否背离"],
                    "decision": "NOTIFY",
                },
            },
        )
        session.add(signal)
        await session.commit()
        return signal.id


class RecordingWebhook:
    """记录公共发送边界调用的确定性飞书替身。"""

    def __init__(self) -> None:
        self.cards: list[SignalNotificationCard] = []

    async def send(
        self, card: SignalNotificationCard, *, attempt_id: str
    ) -> NotificationReceipt:
        """保存卡片并返回确定性成功回执。"""
        self.cards.append(card)
        return NotificationReceipt(
            provider_message_id=f"om_{attempt_id}",
            delivered_at=datetime(2026, 8, 24, 11, 1, tzinfo=UTC),
            http_status=200,
        )


@pytest.mark.asyncio
async def test_retryable_500_is_preserved_then_retry_succeeds_once(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """飞书 500 留下失败审计，下一次调用可重试且成功后停止外发。"""
    signal_id = await _seed_notified_signal(session_factory)
    webhook = FailOnceWebhook()
    clock = MutableClock(datetime(2026, 8, 24, 11, 5, tzinfo=UTC))
    service = NotificationService(
        session_factory,
        webhook,
        web_base_url="https://whysignal.example",
        clock=clock,
    )

    failed = await service.deliver(signal_id)
    premature = await service.deliver(signal_id)
    clock.now += timedelta(seconds=30)
    succeeded = await service.deliver(signal_id)
    idempotent = await service.deliver(signal_id)

    async with session_factory() as session:
        failed_count = await session.scalar(
            select(func.count())
            .select_from(NotificationAttemptRecord)
            .where(NotificationAttemptRecord.status == "FAILED")
        )
        success_count = await session.scalar(
            select(func.count())
            .select_from(NotificationAttemptRecord)
            .where(NotificationAttemptRecord.status == "SUCCEEDED")
        )
    assert failed.status == "FAILED" and failed.retryable is True
    assert premature.status == "FAILED" and premature.attempt_id == failed.attempt_id
    assert succeeded.status == "SUCCEEDED"
    assert idempotent.attempt_id == succeeded.attempt_id
    assert webhook.calls == 2
    assert failed_count == 1
    assert success_count == 1


@pytest.mark.asyncio
async def test_recovery_queue_only_processes_due_failed_delivery(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """worker 恢复入口不得提前重试，到期后才投递 FAILED attempt。"""
    signal_id = await _seed_notified_signal(session_factory)
    webhook = FailOnceWebhook()
    clock = MutableClock(datetime(2026, 8, 24, 11, 5, tzinfo=UTC))
    service = NotificationService(
        session_factory,
        webhook,
        web_base_url="https://whysignal.example",
        clock=clock,
    )
    await service.deliver(signal_id)

    before_due = await service.recover_due()
    clock.now += timedelta(seconds=30)
    at_due = await service.recover_due()

    assert before_due == ()
    assert len(at_due) == 1 and at_due[0].status == "SUCCEEDED"
    assert webhook.calls == 2


@pytest.mark.asyncio
async def test_recovery_quarantines_stale_pending_without_resending(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """进程遗留 PENDING 只能转 UNKNOWN，恢复队列绝不能猜测为安全失败后重发。"""
    signal_id = await _seed_notified_signal(session_factory)
    now = datetime(2026, 8, 24, 11, 5, tzinfo=UTC)
    async with session_factory() as session:
        session.add(
            NotificationAttemptRecord(
                signal_id=signal_id,
                channel="FEISHU",
                status="PENDING",
                idempotency_key="stale-pending-key",
                response_snapshot={"payload_hash": "unknown-after-crash"},
                attempt_count=1,
                created_at=now - timedelta(minutes=5),
            )
        )
        await session.commit()
    webhook = RecordingWebhook()
    service = NotificationService(
        session_factory,
        webhook,
        web_base_url="https://whysignal.example",
        clock=lambda: now,
    )

    outcomes = await service.recover_due()

    async with session_factory() as session:
        attempt = await session.scalar(
            select(NotificationAttemptRecord).where(
                NotificationAttemptRecord.signal_id == signal_id
            )
        )
    assert outcomes == ()
    assert webhook.cards == []
    assert attempt is not None and attempt.status == "UNKNOWN"
    assert attempt.next_attempt_at is None


@pytest.mark.asyncio
async def test_retry_queue_stops_after_finite_bounded_attempts(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """连续明确 500 只尝试三次，并按 30/60 秒有界退避后永久停止。"""
    signal_id = await _seed_notified_signal(session_factory)
    webhook = AlwaysFailingWebhook()
    clock = MutableClock(datetime(2026, 8, 24, 11, 5, tzinfo=UTC))
    service = NotificationService(
        session_factory,
        webhook,
        web_base_url="https://whysignal.example",
        clock=clock,
        max_attempts=3,
        retry_base_seconds=30,
        retry_max_seconds=60,
    )

    await service.deliver(signal_id)
    clock.now += timedelta(seconds=30)
    await service.recover_due()
    clock.now += timedelta(seconds=60)
    third = await service.recover_due()
    clock.now += timedelta(hours=1)
    exhausted = await service.recover_due()

    async with session_factory() as session:
        attempts = list(
            await session.scalars(
                select(NotificationAttemptRecord)
                .where(NotificationAttemptRecord.signal_id == signal_id)
                .order_by(NotificationAttemptRecord.attempt_count)
            )
        )
    assert len(third) == 1 and third[0].retryable is False
    assert exhausted == ()
    assert webhook.calls == 3
    assert [attempt.attempt_count for attempt in attempts] == [1, 2, 3]
    assert attempts[-1].next_attempt_at is None


class AlwaysFailingWebhook:
    """每次都返回明确 500 的重试上限测试边界。"""

    def __init__(self) -> None:
        self.calls = 0

    async def send(
        self, card: SignalNotificationCard, *, attempt_id: str
    ) -> NotificationReceipt:
        """返回可安全重试的明确 HTTP 失败。"""
        del card, attempt_id
        self.calls += 1
        raise NotificationDeliveryError(
            "FEISHU_HTTP_500", retryable=True, http_status=500
        )


class MutableClock:
    """让 retry backoff 测试不依赖真实等待。"""

    def __init__(self, now: datetime) -> None:
        self.now = now

    def __call__(self) -> datetime:
        """返回测试控制的 UTC 当前时间。"""
        return self.now


class FailOnceWebhook:
    """第一次返回 500、第二次成功的外部 HTTP 边界替身。"""

    def __init__(self) -> None:
        self.calls = 0

    async def send(
        self, card: SignalNotificationCard, *, attempt_id: str
    ) -> NotificationReceipt:
        """模拟可重试服务端错误，不携带 webhook 或敏感载荷。"""
        del card
        self.calls += 1
        if self.calls == 1:
            raise NotificationDeliveryError(
                "FEISHU_HTTP_500", retryable=True, http_status=500
            )
        return NotificationReceipt(
            provider_message_id=f"om_{attempt_id}",
            delivered_at=datetime(2026, 8, 24, 11, 2, tzinfo=UTC),
            http_status=200,
        )


@pytest.mark.asyncio
async def test_timeout_becomes_unknown_and_is_never_automatically_retried(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """无 provider 幂等键时，timeout 可能已经送达，必须停在 UNKNOWN 等人工对账。"""
    signal_id = await _seed_notified_signal(session_factory)
    webhook = TimeoutWebhook()
    service = NotificationService(
        session_factory,
        webhook,
        web_base_url="https://whysignal.example",
    )

    first = await service.deliver(signal_id)
    second = await service.deliver(signal_id)

    async with session_factory() as session:
        attempts = list(
            await session.scalars(
                select(NotificationAttemptRecord).where(
                    NotificationAttemptRecord.signal_id == signal_id
                )
            )
        )
    assert first.status == "UNKNOWN"
    assert second.status == "UNKNOWN"
    assert second.attempt_id == first.attempt_id
    assert webhook.calls == 1
    assert [attempt.status for attempt in attempts] == ["UNKNOWN"]


class TimeoutWebhook:
    """模拟已发出请求但未收到响应的外部不确定结果。"""

    def __init__(self) -> None:
        self.calls = 0

    async def send(
        self, card: SignalNotificationCard, *, attempt_id: str
    ) -> NotificationReceipt:
        """以 delivery_uncertain 标记 timeout 不能安全重放。"""
        del card, attempt_id
        self.calls += 1
        raise NotificationDeliveryError(
            "FEISHU_TIMEOUT",
            retryable=False,
            delivery_uncertain=True,
        )


@pytest.mark.parametrize(
    "response_body",
    (
        b'{"code":',
        b"{}",
        b'{"success":true}',
    ),
    ids=("truncated-json", "missing-business-status", "schema-drift"),
)
@pytest.mark.asyncio
async def test_ambiguous_feishu_2xx_becomes_unknown_and_is_never_retried(
    session_factory: async_sessionmaker[AsyncSession],
    response_body: bytes,
) -> None:
    """无法明确判断业务结果的 2xx 只能隔离为 UNKNOWN，绝不能重复外发。"""
    signal_id = await _seed_notified_signal(session_factory)
    calls = 0

    async def handle(request: httpx.Request) -> httpx.Response:
        """返回 JSON 截断、缺状态或漂移 schema，模拟不确定渠道回执。"""
        nonlocal calls
        del request
        calls += 1
        return httpx.Response(
            200,
            content=response_body,
            headers={"Content-Type": "application/json"},
        )

    adapter = FeishuWebhookClient(
        "https://open.feishu.cn/open-apis/bot/v2/hook/ambiguous-response",
        transport=httpx.MockTransport(handle),
    )
    service = NotificationService(
        session_factory,
        adapter,
        web_base_url="https://whysignal.example",
    )
    try:
        first = await service.deliver(signal_id)
        repeated = await service.deliver(signal_id)
        recovered = await service.recover_due()
    finally:
        await adapter.aclose()

    async with session_factory() as session:
        attempts = list(
            await session.scalars(
                select(NotificationAttemptRecord).where(
                    NotificationAttemptRecord.signal_id == signal_id
                )
            )
        )
    assert first.status == "UNKNOWN"
    assert first.retryable is False
    assert repeated.status == "UNKNOWN"
    assert recovered == ()
    assert calls == 1
    assert [attempt.status for attempt in attempts] == ["UNKNOWN"]


@pytest.mark.asyncio
async def test_cancelled_send_is_quarantined_as_unknown_before_cancellation_propagates(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """HTTP 边界中的 CancelledError 不能留下可重试 PENDING，也不能被服务吞掉。"""
    signal_id = await _seed_notified_signal(session_factory)
    webhook = CancellableWebhook()
    service = NotificationService(
        session_factory,
        webhook,
        web_base_url="https://whysignal.example",
    )
    delivery = asyncio.create_task(service.deliver(signal_id))
    await webhook.started.wait()
    delivery.cancel()

    with pytest.raises(asyncio.CancelledError):
        await delivery

    recovered = await service.deliver(signal_id)
    async with session_factory() as session:
        attempt = await session.scalar(
            select(NotificationAttemptRecord).where(
                NotificationAttemptRecord.signal_id == signal_id
            )
        )
    assert recovered.status == "UNKNOWN"
    assert webhook.calls == 1
    assert attempt is not None and attempt.status == "UNKNOWN"


@pytest.mark.asyncio
async def test_success_response_with_persistence_failure_becomes_unknown(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """渠道已确认成功但本地成功更新失败时，后续调用不得再次外发。"""
    signal_id = await _seed_notified_signal(session_factory)
    async with session_factory() as session, session.begin():
        await session.execute(
            text(
                "CREATE OR REPLACE FUNCTION task7_reject_notification_success() "
                "RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
                "IF NEW.status = 'SUCCEEDED' THEN RAISE EXCEPTION 'injected persistence failure'; "
                "END IF; RETURN NEW; END $$"
            )
        )
        await session.execute(
            text(
                "CREATE TRIGGER task7_reject_notification_success "
                "BEFORE UPDATE ON notification_attempts FOR EACH ROW "
                "EXECUTE FUNCTION task7_reject_notification_success()"
            )
        )
    webhook = RecordingWebhook()
    service = NotificationService(
        session_factory,
        webhook,
        web_base_url="https://whysignal.example",
    )
    try:
        outcome = await service.deliver(signal_id)
        repeated = await service.deliver(signal_id)
    finally:
        async with session_factory() as session, session.begin():
            await session.execute(
                text(
                    "DROP TRIGGER IF EXISTS task7_reject_notification_success "
                    "ON notification_attempts"
                )
            )
            await session.execute(
                text("DROP FUNCTION IF EXISTS task7_reject_notification_success()")
            )

    assert outcome.status == "UNKNOWN"
    assert repeated.status == "UNKNOWN"
    assert len(webhook.cards) == 1


class CancellableWebhook:
    """请求已开始后一直等待 cancellation 的外部边界。"""

    def __init__(self) -> None:
        self.started = asyncio.Event()
        self.calls = 0

    async def send(
        self, card: SignalNotificationCard, *, attempt_id: str
    ) -> NotificationReceipt:
        """进入可能已发送窗口后等待取消。"""
        del card, attempt_id
        self.calls += 1
        self.started.set()
        await asyncio.Event().wait()
        raise AssertionError("不可达")


@pytest.mark.asyncio
async def test_feishu_adapter_sends_interactive_card_to_fixed_https_url(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """飞书 adapter 只使用构造时固定 HTTPS URL，并发送完整依据交互卡片。"""
    caplog.set_level("INFO")
    webhook_url = "https://open.feishu.cn/open-apis/bot/v2/hook/secret-token"
    captured: list[httpx.Request] = []

    async def handle(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return httpx.Response(200, json={"code": 0, "msg": "success"})

    card = _notification_card()
    adapter = FeishuWebhookClient(
        webhook_url,
        transport=httpx.MockTransport(handle),
    )
    try:
        receipt = await adapter.send(card, attempt_id="attempt-safe-id")
    finally:
        await adapter.aclose()

    body = json.loads(captured[0].content)
    serialized = json.dumps(body, ensure_ascii=False)
    assert str(captured[0].url) == webhook_url
    assert body["msg_type"] == "interactive"
    assert "OI 在窗口内上升" in serialized
    assert "价格尚未明显变化" in serialized
    assert card.feedback_url in serialized
    assert "account" not in serialized.lower()
    assert "position" not in serialized.lower()
    assert receipt.http_status == 200
    assert webhook_url not in caplog.text
    assert "secret-token" not in caplog.text


def _notification_card() -> SignalNotificationCard:
    """生成不含账户、仓位和交易动作的完整通知卡片。"""
    signal_id = UUID("11111111-1111-1111-1111-111111111111")
    as_of = datetime(2026, 8, 24, 11, 0, tzinfo=UTC)
    return SignalNotificationCard(
        signal_id=signal_id,
        instrument="BTC-USDT-SWAP",
        summary="空头拥挤候选观察事件，不构成投资建议。",
        data_as_of=as_of,
        latest_observed_at=as_of - timedelta(seconds=10),
        oldest_component_observed_at=as_of - timedelta(seconds=10),
        data_age_seconds=10,
        data_freshness_threshold_seconds=15,
        validation_status="UNVALIDATED_DEMO_DEFAULT",
        validation_warning="演示阈值，未经历史验证",
        confirmed_facts=[
            {"claim": "OI 在窗口内上升。", "evidence_refs": ["ref:oi"]}
        ],
        supporting_evidence=[
            {"claim": "资金费率连续为负。", "evidence_refs": ["ref:funding"]}
        ],
        counter_evidence=[
            {"claim": "价格尚未明显变化。", "evidence_refs": ["ref:price"]}
        ],
        unknowns=["外部事件影响未知"],
        explanation="当前只形成值得观察的候选。",
        confidence=0.75,
        next_conditions=["继续观察 OI 与价格是否背离"],
        evidence_url=f"https://whysignal.example/api/signals/{signal_id}/evidence",
        feedback_url=f"https://whysignal.example/signals/{signal_id}",
        disclaimer="仅用于信息研究，不构成投资建议。",
    )


@pytest.mark.asyncio
async def test_unconfigured_webhook_skips_external_delivery_but_keeps_signal_queryable(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """未配置飞书时不制造失败记录，站内 NOTIFIED 信号仍是可查询事实源。"""
    signal_id = await _seed_notified_signal(session_factory)
    service = NotificationService(
        session_factory,
        None,
        web_base_url="https://whysignal.example",
    )

    outcome = await service.deliver(signal_id)

    async with session_factory() as session:
        signal = await session.get(SignalRecord, signal_id)
        notification_count = await session.scalar(
            select(func.count()).select_from(NotificationAttemptRecord)
        )
    assert outcome.status == "SKIPPED"
    assert outcome.reason == "FEISHU_NOT_CONFIGURED"
    assert signal is not None and signal.status == "NOTIFIED"
    assert notification_count == 0


@pytest.mark.parametrize("status", ["SUPPRESSED", "INCONCLUSIVE"])
@pytest.mark.asyncio
async def test_non_notified_terminal_signal_never_crosses_external_boundary(
    session_factory: async_sessionmaker[AsyncSession],
    status: str,
) -> None:
    """压制和无法判断都保留站内记录，但绝不能触发飞书发送。"""
    signal_id = await _seed_notified_signal(session_factory)
    async with session_factory() as session, session.begin():
        signal = await session.get(SignalRecord, signal_id)
        assert signal is not None
        signal.status = SignalStatus(status)
    webhook = RecordingWebhook()
    outcome = await NotificationService(
        session_factory,
        webhook,
        web_base_url="https://whysignal.example",
    ).deliver(signal_id)

    assert outcome.status == "SKIPPED"
    assert outcome.reason == "SIGNAL_NOT_NOTIFIED"
    assert webhook.cards == []


@pytest.mark.asyncio
async def test_success_key_rejects_changed_card_payload(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """成功通知后的信号快照若异常改变，不得用同一业务键静默跳过。"""
    signal_id = await _seed_notified_signal(session_factory)
    webhook = RecordingWebhook()
    service = NotificationService(
        session_factory,
        webhook,
        web_base_url="https://whysignal.example",
    )
    await service.deliver(signal_id)
    async with session_factory() as session, session.begin():
        signal = await session.get(SignalRecord, signal_id)
        assert signal is not None
        signal.summary = "被异常改写的卡片摘要"

    with pytest.raises(NotificationPayloadConflict, match="不同 payload"):
        await service.deliver(signal_id)
    assert len(webhook.cards) == 1


@pytest.mark.asyncio
async def test_feishu_timeout_is_retryable_without_leaking_url(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """网络 timeout 被稳定分类为不确定态，INFO 日志也不包含固定 webhook。"""
    caplog.set_level("INFO")
    webhook_url = "https://open.feishu.cn/open-apis/bot/v2/hook/timeout-secret"

    async def timeout(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("timed out", request=request)

    adapter = FeishuWebhookClient(webhook_url, transport=httpx.MockTransport(timeout))
    try:
        with pytest.raises(NotificationDeliveryError) as raised:
            await adapter.send(_notification_card(), attempt_id="safe-timeout-attempt")
    finally:
        await adapter.aclose()

    assert raised.value.code == "FEISHU_TIMEOUT"
    assert raised.value.retryable is False
    assert raised.value.delivery_uncertain is True
    assert webhook_url not in caplog.text
    assert "timeout-secret" not in caplog.text


@pytest.mark.asyncio
async def test_feishu_adapter_accepts_documented_legacy_success_shape() -> None:
    """飞书 webhook 的 StatusCode=0 成功响应不能被误判为不可重试失败。"""

    async def handle(request: httpx.Request) -> httpx.Response:
        del request
        return httpx.Response(
            200,
            json={"Extra": None, "StatusCode": 0, "StatusMessage": "success"},
        )

    adapter = FeishuWebhookClient(
        "https://open.feishu.cn/open-apis/bot/v2/hook/legacy-success",
        transport=httpx.MockTransport(handle),
    )
    try:
        receipt = await adapter.send(_notification_card(), attempt_id="legacy-attempt")
    finally:
        await adapter.aclose()

    assert receipt.http_status == 200


@pytest.mark.asyncio
async def test_feishu_explicit_nonzero_business_code_is_definite_retryable_failure() -> None:
    """明确非零业务码证明本次未送达，可进入有界 FAILED 重试策略。"""

    async def handle(request: httpx.Request) -> httpx.Response:
        """返回可解析且明确失败的飞书业务响应。"""
        del request
        return httpx.Response(200, json={"code": 19001, "msg": "rate limited"})

    adapter = FeishuWebhookClient(
        "https://open.feishu.cn/open-apis/bot/v2/hook/business-failure",
        transport=httpx.MockTransport(handle),
    )
    try:
        with pytest.raises(NotificationDeliveryError) as raised:
            await adapter.send(_notification_card(), attempt_id="business-failure")
    finally:
        await adapter.aclose()

    assert raised.value.code == "FEISHU_REJECTED"
    assert raised.value.retryable is True
    assert raised.value.delivery_uncertain is False


@pytest.mark.asyncio
async def test_feishu_retry_after_is_safely_parsed_for_retry_queue() -> None:
    """429 的 Retry-After 只解析标准秒数，异常输入交由有界默认退避处理。"""
    responses = iter(("120", "not-a-date"))

    async def handle(request: httpx.Request) -> httpx.Response:
        del request
        return httpx.Response(
            429,
            headers={"Retry-After": next(responses)},
            json={"code": 19001, "msg": "rate limited"},
        )

    adapter = FeishuWebhookClient(
        "https://open.feishu.cn/open-apis/bot/v2/hook/retry-after",
        transport=httpx.MockTransport(handle),
    )
    try:
        with pytest.raises(NotificationDeliveryError) as numeric:
            await adapter.send(_notification_card(), attempt_id="retry-after-1")
        with pytest.raises(NotificationDeliveryError) as invalid:
            await adapter.send(_notification_card(), attempt_id="retry-after-2")
    finally:
        await adapter.aclose()

    assert numeric.value.retry_after_seconds == 120
    assert invalid.value.retry_after_seconds is None
