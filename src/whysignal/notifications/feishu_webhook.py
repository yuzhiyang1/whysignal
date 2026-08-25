"""固定 HTTPS 地址的飞书自定义机器人 webhook adapter。"""

import logging
import re
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import cast
from urllib.parse import urlsplit

import httpx

from whysignal.config import validate_feishu_webhook_url
from whysignal.evidence.models import JsonValue
from whysignal.notifications.models import NotificationReceipt, SignalNotificationCard
from whysignal.notifications.ports import NotificationDeliveryError

logger = logging.getLogger(__name__)


class _HttpxUrlRedactionFilter(logging.Filter):
    """在 httpx 生成日志文本前抹除 URL 路径、查询和用户信息。"""

    _URL_PATTERN = re.compile(r"https?://[^\s\"]+")

    def filter(self, record: logging.LogRecord) -> bool:
        """只改变日志副本语义，不影响真实 HTTP 请求地址。"""
        message = record.getMessage()
        record.msg = self._URL_PATTERN.sub(_redacted_url, message)
        record.args = ()
        return True


def _redacted_url(match: re.Match[str]) -> str:
    """仅保留协议和主机，任何 secret path 都不会进入日志。"""
    parsed = urlsplit(match.group(0))
    host = parsed.hostname or "redacted-host"
    if parsed.port is not None:
        host = f"{host}:{parsed.port}"
    return f"{parsed.scheme}://{host}/<redacted>"


def _install_httpx_url_redaction() -> None:
    """为共享 httpx logger 安装一次通用 URL 脱敏保护。"""
    httpx_logger = logging.getLogger("httpx")
    if not any(isinstance(item, _HttpxUrlRedactionFilter) for item in httpx_logger.filters):
        httpx_logger.addFilter(_HttpxUrlRedactionFilter())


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
        _install_httpx_url_redaction()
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
                retryable=False,
                delivery_uncertain=True,
            ) from error
        except httpx.RequestError as error:
            logger.warning("飞书通知网络失败 attempt_id=%s", attempt_id)
            raise NotificationDeliveryError(
                "FEISHU_NETWORK_ERROR",
                retryable=False,
                delivery_uncertain=True,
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
                retry_after_seconds=_parse_retry_after(
                    response.headers.get("Retry-After")
                ),
            )
        try:
            payload = response.json()
        except ValueError as error:
            raise NotificationDeliveryError(
                "FEISHU_INVALID_RESPONSE",
                retryable=False,
                http_status=response.status_code,
                delivery_uncertain=True,
            ) from error
        business_code = _business_status_code(payload)
        if business_code is None:
            raise NotificationDeliveryError(
                "FEISHU_RESPONSE_UNCERTAIN",
                retryable=False,
                http_status=response.status_code,
                delivery_uncertain=True,
            )
        if business_code != 0:
            raise NotificationDeliveryError(
                "FEISHU_REJECTED",
                retryable=True,
                http_status=response.status_code,
            )
        provider_message_id = _provider_message_id(payload, response, attempt_id)
        return NotificationReceipt(
            provider_message_id=provider_message_id,
            delivered_at=datetime.now(UTC),
            http_status=response.status_code,
        )


def _business_status_code(payload: object) -> int | None:
    """只识别飞书已知整数状态字段；缺失、类型漂移或字段冲突均视为不确定。"""
    if not isinstance(payload, dict):
        return None
    status_codes: list[int] = []
    for field_name in ("code", "StatusCode"):
        if field_name not in payload:
            continue
        value = payload[field_name]
        # bool 是 int 子类，但不是飞书业务状态码，不能误判 False 为成功。
        if isinstance(value, bool) or not isinstance(value, int):
            return None
        status_codes.append(value)
    if not status_codes or any(code != status_codes[0] for code in status_codes):
        return None
    return status_codes[0]


def _interactive_payload(card: SignalNotificationCard) -> dict[str, JsonValue]:
    """生成只含信号依据和 Web 入口的飞书交互卡片。"""
    sections = (
        ("已确认事实", card.confirmed_facts),
        ("支持证据", card.supporting_evidence),
        ("反向证据", card.counter_evidence),
    )
    lines = [
        f"**数据时间（UTC）** {card.data_as_of.isoformat()}",
        (
            f"**数据新鲜度** {card.data_age_seconds:.1f} 秒 / "
            f"阈值 {card.data_freshness_threshold_seconds:.1f} 秒"
        ),
        (
            "**最旧组件时间（UTC）** "
            f"{card.oldest_component_observed_at.isoformat()}"
        ),
        f"**规则验证状态** {card.validation_status}",
    ]
    if card.validation_warning is not None:
        lines.append(f"**警告** {card.validation_warning}")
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


def _parse_retry_after(value: str | None) -> float | None:
    """只接受标准整数秒或 HTTP-date，格式异常时安全回退到本地退避。"""
    if value is None:
        return None
    normalized = value.strip()
    if normalized.isascii() and normalized.isdigit() and len(normalized) <= 10:
        return float(int(normalized))
    try:
        retry_at = parsedate_to_datetime(normalized)
    except (TypeError, ValueError, OverflowError):
        return None
    if retry_at.tzinfo is None:
        return None
    return max(0.0, (retry_at.astimezone(UTC) - datetime.now(UTC)).total_seconds())
