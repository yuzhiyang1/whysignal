"""WhySignal 的启动配置与安全边界。"""

import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Literal
from urllib.parse import unquote, urlparse

from pydantic import field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """仅允许演示模式和 BTC-USDT-SWAP 的应用配置。

    WhySignal v0.1 不持有 OKX 私有凭证，因此检测到相关环境变量就拒绝启动，
    避免未来代码误用该进程执行下单、账户或提现等私有接口。
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="forbid",
    )

    # v0.1 的行情范围被固定为唯一合约，禁止通过配置扩展交易标的。
    instrument: Literal["BTC-USDT-SWAP"] = "BTC-USDT-SWAP"
    mode: Literal["demo"] = "demo"
    database_url: str = "postgresql+asyncpg://localhost:5432/whysignal"
    model_base_url: str = "https://api.openai.com/v1"
    model_name: str = "gpt-4.1-mini"
    feishu_webhook_url: str = ""
    web_base_url: str = "http://localhost:5173"
    cursor_secret: str
    semantica_path: Path = Path("./data/semantica/")

    @field_validator("cursor_secret")
    @classmethod
    def require_cursor_secret_strength(cls, value: str) -> str:
        """游标签名密钥至少 32 字符，避免短口令被离线猜测。"""
        if len(value.encode("utf-8")) < 32:
            raise ValueError("cursor_secret 至少需要 32 字节")
        return value

    @field_validator("feishu_webhook_url")
    @classmethod
    def require_fixed_feishu_https_url(cls, value: str) -> str:
        """仅允许空值或飞书官方固定 HTTPS 自定义机器人地址。"""
        if value:
            validate_feishu_webhook_url(value)
        return value

    @model_validator(mode="before")
    @classmethod
    def reject_private_okx_credentials(cls, values: Any) -> Any:
        """拒绝 OKX 私有凭证，保持服务只读且不具备资金操作能力。"""
        credential_names = (
            "OKX_API_KEY",
            "OKX_SECRET_KEY",
            "OKX_PASSPHRASE",
        )
        supplied_values = values if isinstance(values, Mapping) else {}
        found_names = [
            name
            for name in credential_names
            if name in os.environ or name in supplied_values
        ]
        if found_names:
            raise ValueError(f"不接受 OKX 私有凭证：{', '.join(found_names)}")
        return values


def validate_feishu_webhook_url(webhook_url: str) -> None:
    """阻止 webhook 配置指向内网、明文 HTTP 或携带额外动态参数。"""
    parsed = urlparse(webhook_url)
    allowed_hosts = {"open.feishu.cn", "open.larksuite.com"}
    try:
        port = parsed.port
    except ValueError as error:
        raise ValueError("feishu_webhook_url 必须是飞书官方固定 HTTPS webhook URL") from error
    decoded_path = unquote(parsed.path)
    path_prefix = "/open-apis/bot/v2/hook/"
    token = decoded_path.removeprefix(path_prefix)
    exact_token_path = (
        decoded_path.startswith(path_prefix)
        and bool(token)
        and "/" not in token
        and token.isascii()
        and all(character.isalnum() or character in "-_" for character in token)
    )
    if (
        parsed.scheme != "https"
        or parsed.hostname not in allowed_hosts
        or port not in (None, 443)
        or parsed.username is not None
        or parsed.password is not None
        or not exact_token_path
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError("feishu_webhook_url 必须是飞书官方固定 HTTPS webhook URL")
