from pathlib import Path

import pytest
from pydantic import ValidationError

from whysignal.config import Settings, validate_feishu_webhook_url

_TEST_CURSOR_SECRET = "test-only-cursor-secret-with-at-least-32-bytes"


def test_settings_rejects_private_okx_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    """进程环境中出现任何 OKX 私有凭证时，配置必须拒绝启动。"""
    monkeypatch.setenv("OKX_API_KEY", "must-not-exist")

    with pytest.raises(ValidationError, match="不接受 OKX 私有凭证"):
        Settings(cursor_secret=_TEST_CURSOR_SECRET)


def test_settings_has_safe_demo_defaults() -> None:
    """默认配置仅面向 BTC-USDT-SWAP 的本地演示模式。"""
    settings = Settings(cursor_secret=_TEST_CURSOR_SECRET)

    assert settings.instrument == "BTC-USDT-SWAP"
    assert settings.mode == "demo"
    assert settings.semantica_path == Path("./data/semantica/")


def test_settings_rejects_non_https_or_non_feishu_webhook() -> None:
    """Webhook 只能由配置注入飞书官方 HTTPS 地址，阻止动态 SSRF 目标。"""
    with pytest.raises(ValidationError, match="飞书官方固定 HTTPS webhook URL"):
        Settings(
            cursor_secret=_TEST_CURSOR_SECRET,
            feishu_webhook_url="http://127.0.0.1/internal",
        )


@pytest.mark.parametrize(
    "webhook_url",
    [
        "https://open.feishu.cn/open-apis/bot/v2/hook/",
        "https://open.feishu.cn/open-apis/bot/v2/hook/token/extra",
        "https://open.feishu.cn:444/open-apis/bot/v2/hook/token",
        "https://open.larksuite.com/open-apis/bot/v2/hook/token%2Fextra",
        "https://open.feishu.cn/open-apis/bot/v2/hook/中文token",
    ],
)
def test_configured_feishu_webhook_requires_one_nonempty_token_and_default_port(
    webhook_url: str,
) -> None:
    """配置后的飞书地址只能是官方域名、默认 443 和唯一非空 token 段。"""
    with pytest.raises(ValueError, match="飞书官方固定 HTTPS webhook URL"):
        validate_feishu_webhook_url(webhook_url)

    validate_feishu_webhook_url(
        "https://open.feishu.cn:443/open-apis/bot/v2/hook/fixed-token_123"
    )


def test_settings_requires_explicit_cursor_signing_secret(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """启动配置缺少 CURSOR_SECRET 时必须失败，禁止回退到公开固定密钥。"""
    monkeypatch.delenv("CURSOR_SECRET", raising=False)

    with pytest.raises(ValidationError, match="cursor_secret"):
        Settings()


def test_settings_rejects_short_cursor_signing_secret() -> None:
    """跨实例游标签名密钥必须具备最低强度，不能接受短口令。"""
    with pytest.raises(ValidationError, match="cursor_secret 至少需要 32 字节"):
        Settings(cursor_secret="too-short")
