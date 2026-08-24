"""固定 HTTPS 地址的飞书自定义机器人 webhook adapter。"""

import logging
from datetime import UTC, datetime
from typing import cast

import httpx

from whysignal.config import validate_feishu_webhook_url
from whysignal.evidence.models import JsonValue
from whysignal.notifications.models import NotificationReceipt, SignalNotificationCard
from whysignal.notifications.ports import NotificationDeliveryError

logger = logging.getLogger(__name__)


class FeishuWebhookClient:
    """仅向构造时验证过的飞书 HTTPS webhook 发送交互卡片。"""

    def __init__(
        self,
        webhook_url: str,
        *,
        timeout_seconds: float = 5.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        """固定 webhook 与超时，禁止每次请求动态传 URL。"""
        validate_feishu_webhook_url(webhook_url)
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds 必须大于 0")
        self._webhook_url = webhook_url
        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(timeout_seconds),
            transport=transport,
        )

    async def aclose(self) -> None:
        """关闭底层 HTTP 连接池。"""
        await self._client.aclose()

    async def send(
        self, card: SignalNotificationCard, *, attempt_id: str
    ) -> NotificationReceipt:
        """发送交互卡片；日志只记录安全 attempt ID 和 HTTP 状态。"""
        if not attempt_id.strip():
            raise ValueError("attempt_id 不能为空")
        try:
            response = await self._client.post(
                self._webhook_url,
                json=_interactive_payload(card),
            )
        except httpx.TimeoutException as error:
            logger.warning("飞书通知超时 attempt_id=%s", attempt_id)
            raise NotificationDeliveryError(
                "FEISHU_TIMEOUT",
                retryable=True,
            ) from error
        except httpx.RequestError as error:
            logger.warning("飞书通知网络失败 attempt_id=%s", attempt_id)
            raise NotificationDeliveryError(
                "FEISHU_NETWORK_ERROR",
                retryable=True,
            ) from error

        logger.info(
            "飞书通知响应 attempt_id=%s http_status=%s",
            attempt_id,
            response.status_code,
        )
        if response.status_code >= 400:
            raise NotificationDeliveryError(
                f"FEISHU_HTTP_{response.status_code}",
                retryable=response.status_code >= 500 or response.status_code == 429,
                http_status=response.status_code,
            )
        try:
            payload = response.json()
        except ValueError as error:
            raise NotificationDeliveryError(
                "FEISHU_INVALID_RESPONSE",
                retryable=True,
                http_status=response.status_code,
            ) from error
        if not isinstance(payload, dict) or not (
            payload.get("code") == 0 or payload.get("StatusCode") == 0
        ):
            raise NotificationDeliveryError(
                "FEISHU_REJECTED",
                retryable=False,
                http_status=response.status_code,
            )
        provider_message_id = _provider_message_id(payload, response, attempt_id)
        return NotificationReceipt(
            provider_message_id=provider_message_id,
            delivered_at=datetime.now(UTC),
            http_status=response.status_code,
        )


def _interactive_payload(card: SignalNotificationCard) -> dict[str, JsonValue]:
    """生成只含信号依据和 Web 入口的飞书交互卡片。"""
    sections = (
        ("已确认事实", card.confirmed_facts),
        ("支持证据", card.supporting_evidence),
        ("反向证据", card.counter_evidence),
    )
    lines = [
        f"**数据时间（UTC）** {card.data_as_of.isoformat()}",
        f"**数据新鲜度** {card.data_age_seconds:.1f} 秒",
    ]
    for title, claims in sections:
        lines.append(f"**{title}**")
        lines.extend(f"- {claim.claim}" for claim in claims)
    lines.append("**未知项**")
    lines.extend(f"- {item}" for item in card.unknowns)
    lines.extend(
        (
            f"**Agent 解释** {card.explanation}",
            f"**置信度** {card.confidence:.2f}",
            "**后续观察条件**",
        )
    )
    lines.extend(f"- {item}" for item in card.next_conditions)
    lines.extend((f"[查看依据链]({card.evidence_url})", card.disclaimer))
    return {
        "msg_type": "interactive",
        "card": {
            "config": {"wide_screen_mode": True},
            "header": {
                "template": "blue",
                "title": {"tag": "plain_text", "content": card.summary},
            },
            "elements": [
                {
                    "tag": "div",
                    "text": {"tag": "lark_md", "content": "\n".join(lines)},
                },
                {
                    "tag": "action",
                    "actions": [
                        {
                            "tag": "button",
                            "type": "primary",
                            "text": {"tag": "plain_text", "content": "查看详情并反馈"},
                            "url": card.feedback_url,
                        }
                    ],
                },
            ],
        },
    }


def _provider_message_id(
    payload: dict[str, object], response: httpx.Response, attempt_id: str
) -> str:
    """优先使用渠道回执 ID，无 ID 时使用本次安全 attempt 标识。"""
    data = payload.get("data")
    if isinstance(data, dict) and isinstance(data.get("message_id"), str):
        return cast(str, data["message_id"])
    log_id = response.headers.get("X-Tt-Logid")
    return log_id or f"feishu-webhook:{attempt_id}"
