"""通知服务访问外部渠道使用的窄端口。"""

from typing import Protocol

from whysignal.notifications.models import NotificationReceipt, SignalNotificationCard


class NotificationDeliveryError(RuntimeError):
    """已安全分类、可用于重试决策的外部投递失败。"""

    def __init__(
        self,
        code: str,
        *,
        retryable: bool,
        http_status: int | None = None,
        delivery_uncertain: bool = False,
        retry_after_seconds: float | None = None,
    ) -> None:
        super().__init__(code)
        self.code = code
        self.retryable = retryable
        self.http_status = http_status
        self.delivery_uncertain = delivery_uncertain
        self.retry_after_seconds = retry_after_seconds


class NotificationPort(Protocol):
    """向一个固定配置的外部渠道发送信号卡片。"""

    async def send(
        self, card: SignalNotificationCard, *, attempt_id: str
    ) -> NotificationReceipt:
        """发送一次卡片；实现不得让调用方传入 webhook URL。"""
        ...
