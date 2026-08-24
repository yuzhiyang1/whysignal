"""仅访问 allowlist 内 OKX 公共行情端点的只读客户端。"""

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation

import httpx

from whysignal.market.models import (
    SUPPORTED_INSTRUMENT,
    MarketSnapshot,
    OkxPayloadError,
    OkxRequestError,
    OkxResponseError,
)

OKX_PUBLIC_API_BASE_URL = "https://www.okx.com"
_TICKER_PATH = "/api/v5/market/ticker"
_OPEN_INTEREST_PATH = "/api/v5/public/open-interest"
_FUNDING_RATE_PATH = "/api/v5/public/funding-rate"
_ALLOWED_PATHS = frozenset({_TICKER_PATH, _OPEN_INTEREST_PATH, _FUNDING_RATE_PATH})
Sleep = Callable[[float], Awaitable[None]]


class OkxPublicMarketClient:
    """固定 OKX host、固定三条公开 GET 接口的只读行情客户端。"""

    def __init__(
        self,
        *,
        timeout_seconds: float = 5.0,
        max_attempts: int = 3,
        backoff_seconds: float = 0.25,
        transport: httpx.AsyncBaseTransport | None = None,
        sleep: Sleep = asyncio.sleep,
    ) -> None:
        """初始化受限客户端；transport 和 sleep 仅用于离线契约测试。"""
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds 必须大于 0")
        if max_attempts < 1:
            raise ValueError("max_attempts 至少为 1")
        if backoff_seconds < 0:
            raise ValueError("backoff_seconds 不能为负数")
        self._max_attempts = max_attempts
        self._backoff_seconds = backoff_seconds
        self._sleep = sleep
        self._client = httpx.AsyncClient(
            base_url=OKX_PUBLIC_API_BASE_URL,
            timeout=httpx.Timeout(timeout_seconds),
            transport=transport,
        )

    async def __aenter__(self) -> "OkxPublicMarketClient":
        """以 async with 管理底层 HTTP 连接。"""
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: object | None,
    ) -> None:
        """无论采集成功与否都关闭 HTTP 连接。"""
        del exc_type, exc_value, traceback
        await self.aclose()

    async def aclose(self) -> None:
        """显式关闭只读 HTTP 客户端。"""
        await self._client.aclose()

    async def fetch_snapshot(self, instrument: str, as_of: datetime) -> MarketSnapshot:
        """读取三条固定端点并规范化成同一采集周期的完整快照。"""
        _require_supported_instrument(instrument)
        _require_utc(as_of, "as_of")
        ticker = await self._get_success_data(_TICKER_PATH, {"instId": instrument})
        open_interest = await self._get_success_data(
            _OPEN_INTEREST_PATH, {"instType": "SWAP", "instId": instrument}
        )
        funding = await self._get_success_data(_FUNDING_RATE_PATH, {"instId": instrument})
        return MarketSnapshot(
            instrument=instrument,
            price=_decimal(ticker, "last", _TICKER_PATH),
            volume_24h=_decimal(ticker, "vol24h", _TICKER_PATH),
            open_interest=_decimal(open_interest, "oi", _OPEN_INTEREST_PATH),
            funding_rate=_decimal(funding, "fundingRate", _FUNDING_RATE_PATH),
            price_observed_at=_timestamp(ticker, _TICKER_PATH),
            open_interest_observed_at=_timestamp(open_interest, _OPEN_INTEREST_PATH),
            funding_observed_at=_timestamp(funding, _FUNDING_RATE_PATH),
        )

    async def _get_success_data(self, path: str, params: Mapping[str, str]) -> Mapping[str, object]:
        """请求 allowlist 端点，并在瞬态错误后执行有上限的指数退避。"""
        if path not in _ALLOWED_PATHS:  # pragma: no cover - 私有常量被错误修改时的防线
            raise RuntimeError("拒绝访问未列入 allowlist 的 OKX 端点")
        last_reason = "unknown"
        for attempt in range(1, self._max_attempts + 1):
            try:
                response = await self._client.get(path, params=params)
            except (httpx.TimeoutException, httpx.TransportError) as error:
                last_reason = type(error).__name__
            else:
                if response.status_code == 429 or response.status_code >= 500:
                    last_reason = f"HTTP_{response.status_code}"
                elif response.is_error:
                    raise OkxRequestError(
                        f"OKX HTTP 请求失败：{response.status_code}",
                        category="OKX_HTTP_ERROR",
                        endpoint=path,
                    )
                else:
                    return _extract_record(response.json(), path)
            if attempt < self._max_attempts:
                await self._sleep(self._backoff_seconds * (2 ** (attempt - 1)))
        raise OkxRequestError(
            f"OKX 请求在 {self._max_attempts} 次尝试后失败：{last_reason}",
            category="OKX_RETRY_EXHAUSTED",
            endpoint=path,
        )


def _extract_record(payload: object, endpoint: str) -> Mapping[str, object]:
    """校验 OKX code/data/instId，并提取唯一的完整数据记录。"""
    if not isinstance(payload, Mapping):
        raise OkxPayloadError("OKX 响应不是对象", category="OKX_PAYLOAD_INVALID", endpoint=endpoint)
    code = payload.get("code")
    if not isinstance(code, str):
        raise OkxPayloadError(
            "OKX 响应缺少字符串 code",
            category="OKX_PAYLOAD_INVALID",
            endpoint=endpoint,
        )
    if code != "0":
        message = payload.get("msg")
        raise OkxResponseError(code, message if isinstance(message, str) else "", endpoint)
    data = payload.get("data")
    if not isinstance(data, list) or not data:
        raise OkxPayloadError("OKX 响应 data 为空", category="OKX_EMPTY_DATA", endpoint=endpoint)
    record = data[0]
    if not isinstance(record, Mapping):
        raise OkxPayloadError(
            "OKX data 首项不是对象",
            category="OKX_PAYLOAD_INVALID",
            endpoint=endpoint,
        )
    if record.get("instId") != SUPPORTED_INSTRUMENT or record.get("instType") != "SWAP":
        raise OkxPayloadError(
            "OKX 响应标的或类型不符", category="OKX_INSTRUMENT_MISMATCH", endpoint=endpoint
        )
    return record


def _decimal(record: Mapping[str, object], field_name: str, endpoint: str) -> Decimal:
    """把 OKX 字符串数值无损转为 Decimal，拒绝缺失和非法值。"""
    value = record.get(field_name)
    if not isinstance(value, str) or not value.strip():
        raise OkxPayloadError(
            f"OKX 响应缺少数值字段 {field_name}", category="OKX_PAYLOAD_INVALID", endpoint=endpoint
        )
    try:
        return Decimal(value)
    except InvalidOperation as error:
        raise OkxPayloadError(
            f"OKX 数值字段 {field_name} 非法", category="OKX_PAYLOAD_INVALID", endpoint=endpoint
        ) from error


def _timestamp(record: Mapping[str, object], endpoint: str) -> datetime:
    """把 OKX 毫秒时间戳精确转换为 UTC aware datetime。"""
    milliseconds = _decimal(record, "ts", endpoint)
    if milliseconds != milliseconds.to_integral_value():
        raise OkxPayloadError(
            "OKX ts 必须为整数毫秒",
            category="OKX_PAYLOAD_INVALID",
            endpoint=endpoint,
        )
    try:
        return datetime.fromtimestamp(int(milliseconds) / 1000, tz=UTC)
    except (OverflowError, OSError, ValueError) as error:
        raise OkxPayloadError(
            "OKX ts 超出 datetime 范围",
            category="OKX_PAYLOAD_INVALID",
            endpoint=endpoint,
        ) from error


def _require_supported_instrument(instrument: str) -> None:
    """禁止客户端访问 WhySignal v0.1 范围外的标的。"""
    if instrument != SUPPORTED_INSTRUMENT:
        raise ValueError("WhySignal v0.1 只支持 BTC-USDT-SWAP")


def _require_utc(value: datetime, field_name: str) -> None:
    """确保采集时刻携带 UTC 时区。"""
    if value.tzinfo is None or value.utcoffset() != UTC.utcoffset(value):
        raise ValueError(f"{field_name} 必须使用 UTC aware datetime")
