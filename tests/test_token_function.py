from typing import Callable, List

import httpx
from pytest import mark, raises

from upstash_redis import Redis
from upstash_redis.asyncio import Redis as AsyncRedis
from upstash_redis.errors import UpstashError
from upstash_redis.http import make_headers

URL = "https://example.upstash.io"


def _transport(
    seen: List[str], fail_first: bool = False
) -> Callable[[httpx.Request], httpx.Response]:
    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.headers.get("Authorization", ""))
        if fail_first and len(seen) == 1:
            raise httpx.ConnectError("boom", request=request)
        if request.url.path.endswith("/pipeline"):
            return httpx.Response(200, json=[{"result": "OK"}, {"result": "OK"}])
        return httpx.Response(200, json={"result": "OK"})

    return handler


def _sync_client(token, seen: List[str], **kwargs) -> Redis:
    redis = Redis(URL, token, rest_encoding=None, allow_telemetry=False, **kwargs)
    redis._http._client = httpx.Client(transport=httpx.MockTransport(_transport(seen)))
    return redis


def _async_client(token, seen: List[str], fail_first: bool = False) -> AsyncRedis:
    redis = AsyncRedis(
        URL,
        token,
        rest_encoding=None,
        allow_telemetry=False,
        rest_retries=1,
        rest_retry_interval=0,
    )
    redis._http._client = httpx.AsyncClient(
        transport=httpx.MockTransport(_transport(seen, fail_first))
    )
    return redis


def test_make_headers_without_token() -> None:
    assert "Authorization" not in make_headers(None, None, False)


def test_string_token_is_unchanged() -> None:
    seen: List[str] = []
    redis = _sync_client("static", seen)
    assert redis._headers["Authorization"] == "Bearer static"
    redis.set("a", "b")
    assert seen == ["Bearer static"]


def test_token_function_is_called_per_request() -> None:
    seen: List[str] = []
    tokens = iter(["t1", "t2", "t3"])
    redis = _sync_client(lambda: next(tokens), seen)
    assert "Authorization" not in redis._headers

    redis.set("a", "b")
    redis.get("a")
    pipeline = redis.pipeline()
    pipeline.set("a", "b")
    pipeline.set("c", "d")
    pipeline.exec()

    assert seen == ["Bearer t1", "Bearer t2", "Bearer t3"]


def test_token_function_is_called_per_retry() -> None:
    seen: List[str] = []
    tokens = iter(["t1", "t2"])
    redis = Redis(
        URL,
        lambda: next(tokens),
        rest_encoding=None,
        allow_telemetry=False,
        rest_retries=1,
        rest_retry_interval=0,
    )
    redis._http._client = httpx.Client(
        transport=httpx.MockTransport(_transport(seen, fail_first=True))
    )

    assert redis.set("a", "b") is True
    assert seen == ["Bearer t1", "Bearer t2"]


def test_failing_token_function_raises_once() -> None:
    seen: List[str] = []
    calls = 0

    def failing() -> str:
        nonlocal calls
        calls += 1
        raise RuntimeError("no token")

    redis = _sync_client(failing, seen, rest_retries=3, rest_retry_interval=0)

    with raises(UpstashError, match="Failed to get a token from the token function"):
        redis.get("a")

    assert calls == 1
    assert seen == []


@mark.asyncio
async def test_async_accepts_sync_and_async_token_functions() -> None:
    seen: List[str] = []

    async def async_token() -> str:
        return "async"

    await _async_client(lambda: "sync", seen).set("a", "b")
    await _async_client(async_token, seen).set("a", "b")

    assert seen == ["Bearer sync", "Bearer async"]


@mark.asyncio
async def test_async_token_function_is_called_per_retry() -> None:
    seen: List[str] = []
    tokens = iter(["t1", "t2"])

    async def token() -> str:
        return next(tokens)

    assert await _async_client(token, seen, fail_first=True).set("a", "b") is True
    assert seen == ["Bearer t1", "Bearer t2"]


@mark.asyncio
async def test_async_failing_token_function_raises() -> None:
    async def failing() -> str:
        raise RuntimeError("no token")

    seen: List[str] = []
    with raises(UpstashError) as info:
        await _async_client(failing, seen).get("a")

    assert isinstance(info.value.__cause__, RuntimeError)
    assert seen == []
