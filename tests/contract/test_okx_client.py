"""OKX 公共行情响应的离线契约测试。"""

import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import httpx
import pytest

from whysignal.market.models import OkxPayloadError, OkxRequestError, OkxResponseError
from whysignal.market.okx_client import OkxPublicMarketClient

FIXTURE_DIR = Path(__file__).parents[1] / "fixtures" / "okx"
AS_OF = datetime(2026, 8, 24, 10, 0, 2, tzinfo=UTC)


@pytest.mark.asyncio
async def test_fetch_snapshot_normalizes_okx_document_shape_to_decimal_and_utc() -> None:
    """三个官方响应在同一周期内应规范化为精确、带 UTC 时区的快照。"""
    responses = {
        "/api/v5/market/ticker": _fixture("ticker.json"),
        "/api/v5/public/open-interest": _fixture("open_interest.json"),
        "/api/v5/public/funding-rate": _fixture("funding_rate.json"),
    }

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=responses[request.url.path])

    async with OkxPublicMarketClient(transport=httpx.MockTransport(handler)) as client:
        snapshot = await client.fetch_snapshot("BTC-USDT-SWAP", AS_OF)

    assert snapshot.price == Decimal("64234.5")
    assert snapshot.volume_24h == Decimal("123456.789")
    assert snapshot.open_interest == Decimal("2500000.125")
    assert snapshot.funding_rate == Decimal("0.00010000")
    assert snapshot.price_observed_at == datetime(2026, 8, 24, 10, 0, tzinfo=UTC)
    assert snapshot.open_interest_observed_at == datetime(2026, 8, 24, 10, 0, 0, 500000, tzinfo=UTC)
    assert snapshot.funding_observed_at == datetime(2026, 8, 24, 10, 0, 1, tzinfo=UTC)


@pytest.mark.asyncio
async def test_public_requests_use_exact_host_path_and_query_templates() -> None:
    """三个请求必须严格匹配固定 host、path 和 query，不能附带任意参数。"""
    requests: list[httpx.URL] = []
    responses = {
        "/api/v5/market/ticker": _fixture("ticker.json"),
        "/api/v5/public/open-interest": _fixture("open_interest.json"),
        "/api/v5/public/funding-rate": _fixture("funding_rate.json"),
    }

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request.url)
        return httpx.Response(200, json=responses[request.url.path])

    async with OkxPublicMarketClient(transport=httpx.MockTransport(handler)) as client:
        await client.fetch_snapshot("BTC-USDT-SWAP", AS_OF)
        with pytest.raises(TypeError):
            await client._get_success_data(  # type: ignore[attr-defined]
                "/api/v5/market/ticker", {"instId": "BTC-USDT-SWAP", "extra": "blocked"}
            )

    assert [str(url) for url in requests] == [
        "https://www.okx.com/api/v5/market/ticker?instId=BTC-USDT-SWAP",
        "https://www.okx.com/api/v5/public/open-interest?instType=SWAP&instId=BTC-USDT-SWAP",
        "https://www.okx.com/api/v5/public/funding-rate?instId=BTC-USDT-SWAP",
    ]


@pytest.mark.asyncio
async def test_okx_business_error_is_classified_without_retrying() -> None:
    """OKX code 非零是业务响应错误，不应被误判为可重试网络故障。"""
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json=_fixture("error.json"))

    async with OkxPublicMarketClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(OkxResponseError, match="51001") as raised:
            await client.fetch_snapshot("BTC-USDT-SWAP", AS_OF)

    assert raised.value.category == "OKX_RESPONSE_ERROR"
    assert calls == 1


@pytest.mark.asyncio
async def test_empty_data_and_wrong_instrument_are_classified_payload_errors() -> None:
    """空 data 或回包标的错误必须分类失败，不能借用其他标的或历史值。"""
    empty_data = {"code": "0", "msg": "", "data": []}
    wrong_instrument = _fixture("ticker.json")
    wrong_record = wrong_instrument["data"]
    assert isinstance(wrong_record, list)
    assert isinstance(wrong_record[0], dict)
    wrong_record[0]["instId"] = "ETH-USDT-SWAP"
    responses = [empty_data, wrong_instrument]

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=responses.pop(0))

    async with OkxPublicMarketClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(OkxPayloadError, match="data 为空") as empty_error:
            await client.fetch_snapshot("BTC-USDT-SWAP", AS_OF)
        with pytest.raises(OkxPayloadError, match="标的或类型不符") as instrument_error:
            await client.fetch_snapshot("BTC-USDT-SWAP", AS_OF)

    assert empty_error.value.category == "OKX_EMPTY_DATA"
    assert instrument_error.value.category == "OKX_INSTRUMENT_MISMATCH"


@pytest.mark.asyncio
async def test_2xx_html_body_is_classified_as_invalid_json_payload() -> None:
    """HTTP 200 的 HTML 或畸形 JSON 也必须归类为载荷错误，不能泄漏解码异常。"""
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"<html><body>upstream error</body></html>")

    async with OkxPublicMarketClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(OkxPayloadError, match="不是合法 JSON") as raised:
            await client.fetch_snapshot("BTC-USDT-SWAP", AS_OF)

    assert raised.value.category == "OKX_INVALID_JSON"
    assert raised.value.endpoint == "/api/v5/market/ticker"


@pytest.mark.asyncio
async def test_rate_limit_retries_at_most_three_times_with_exponential_backoff() -> None:
    """429 只重试到上限，避免无限请求公共端点。"""
    calls = 0
    delays: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(429, json={"code": "50011", "msg": "Too many requests"})

    async def sleep(delay: float) -> None:
        delays.append(delay)

    async with OkxPublicMarketClient(
        transport=httpx.MockTransport(handler), backoff_seconds=0.5, sleep=sleep
    ) as client:
        with pytest.raises(OkxRequestError, match="3 次") as raised:
            await client.fetch_snapshot("BTC-USDT-SWAP", AS_OF)

    assert raised.value.category == "OKX_RETRY_EXHAUSTED"
    assert calls == 3
    assert delays == [0.5, 1.0]


@pytest.mark.asyncio
async def test_only_btc_usdt_swap_is_accepted_before_any_request() -> None:
    """客户端不能被调用方改造成任意标的或任意公共 URL 的代理。"""
    async with OkxPublicMarketClient(transport=httpx.MockTransport(lambda request: None)) as client:
        with pytest.raises(ValueError, match="BTC-USDT-SWAP"):
            await client.fetch_snapshot("ETH-USDT-SWAP", AS_OF)


@pytest.mark.parametrize(
    ("endpoint", "field_name", "invalid_value"),
    [
        ("/api/v5/market/ticker", "last", "NaN"),
        ("/api/v5/market/ticker", "vol24h", "Infinity"),
        ("/api/v5/public/open-interest", "oi", "-Infinity"),
        ("/api/v5/market/ticker", "last", "0"),
        ("/api/v5/market/ticker", "vol24h", "-1"),
        ("/api/v5/public/open-interest", "oi", "0"),
        ("/api/v5/public/funding-rate", "fundingRate", "NaN"),
    ],
)
@pytest.mark.asyncio
async def test_okx_rejects_non_finite_and_non_positive_market_values(
    endpoint: str,
    field_name: str,
    invalid_value: str,
) -> None:
    """live 边界拒绝非有限数，且价格、成交量和 OI 必须严格为正。"""
    responses = {
        "/api/v5/market/ticker": _fixture("ticker.json"),
        "/api/v5/public/open-interest": _fixture("open_interest.json"),
        "/api/v5/public/funding-rate": _fixture("funding_rate.json"),
    }
    records = responses[endpoint]["data"]
    assert isinstance(records, list) and isinstance(records[0], dict)
    records[0][field_name] = invalid_value

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=responses[request.url.path])

    async with OkxPublicMarketClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(OkxPayloadError, match="有限|正数") as raised:
            await client.fetch_snapshot("BTC-USDT-SWAP", AS_OF)

    assert raised.value.category == "OKX_NUMERIC_DOMAIN_ERROR"


@pytest.mark.parametrize("funding_rate", ["0", "-0.0001"])
@pytest.mark.asyncio
async def test_okx_accepts_finite_zero_or_negative_funding(funding_rate: str) -> None:
    """资金费率允许有限的零和负值，不能套用价格类正数约束。"""
    responses = {
        "/api/v5/market/ticker": _fixture("ticker.json"),
        "/api/v5/public/open-interest": _fixture("open_interest.json"),
        "/api/v5/public/funding-rate": _fixture("funding_rate.json"),
    }
    records = responses["/api/v5/public/funding-rate"]["data"]
    assert isinstance(records, list) and isinstance(records[0], dict)
    records[0]["fundingRate"] = funding_rate

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=responses[request.url.path])

    async with OkxPublicMarketClient(transport=httpx.MockTransport(handler)) as client:
        snapshot = await client.fetch_snapshot("BTC-USDT-SWAP", AS_OF)

    assert snapshot.funding_rate == Decimal(funding_rate)


def _fixture(name: str) -> dict[str, object]:
    """读取镜像 OKX 文档必要字段的离线夹具。"""
    return json.loads((FIXTURE_DIR / name).read_text(encoding="utf-8"))
