"""WhySignal 的启动配置与安全边界。"""

import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Literal

from pydantic import model_validator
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
    semantica_path: Path = Path("./data/semantica/")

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
