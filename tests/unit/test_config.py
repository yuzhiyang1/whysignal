from pathlib import Path

import pytest
from pydantic import ValidationError

from whysignal.config import Settings


def test_settings_rejects_private_okx_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    """进程环境中出现任何 OKX 私有凭证时，配置必须拒绝启动。"""
    monkeypatch.setenv("OKX_API_KEY", "must-not-exist")

    with pytest.raises(ValidationError, match="不接受 OKX 私有凭证"):
        Settings()


def test_settings_has_safe_demo_defaults() -> None:
    """默认配置仅面向 BTC-USDT-SWAP 的本地演示模式。"""
    settings = Settings()

    assert settings.instrument == "BTC-USDT-SWAP"
    assert settings.mode == "demo"
    assert settings.semantica_path == Path("./data/semantica/")
