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
    assert "不构成投资建议" in webhook.cards[0].disclaimer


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
                "feature": {"latest_observed_at": observed_at.isoformat()},
                "investigation_result": {
                    "confirmed_facts": [
                        {"claim": "OI 在窗口内上升。", "evidence_refs": ["ref:oi"]}
                    ],
                    "supporting_evidence": [
                        {"claim": "资金费率连续为负。", "evidence_refs": ["ref:funding"]}
                    ],
                    "counter_evidence": [
                        {"claim": "价格尚未明显变化。", "evidence_refs": ["ref:price"]}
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
    service = NotificationService(
        session_factory,
        webhook,
        web_base_url="https://whysignal.example",
    )

    failed = await service.deliver(signal_id)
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
    assert succeeded.status == "SUCCEEDED"
    assert idempotent.attempt_id == succeeded.attempt_id
    assert webhook.calls == 2
    assert failed_count == 1
    assert success_count == 1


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
async def test_feishu_adapter_sends_interactive_card_to_fixed_https_url(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """飞书 adapter 只使用构造时固定 HTTPS URL，并发送完整依据交互卡片。"""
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
        data_age_seconds=10,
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
    """网络 timeout 被稳定分类为可重试，日志不包含固定 webhook。"""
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
    assert raised.value.retryable is True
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
