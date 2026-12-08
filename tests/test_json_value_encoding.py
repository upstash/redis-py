"""JSON command arguments retain their Python string values on the wire."""

import json
from typing import Any, Literal
from unittest.mock import patch

import httpx
import pytest

from upstash_redis import AsyncRedis, Redis


METHODS = ("set", "mset", "merge", "arrappend", "arrinsert", "arrindex", "strappend")
VALUES = (
    pytest.param("ordinary café", id="unicode-control"),
    pytest.param('A quote: "yes"', id="quotes"),
    pytest.param(r"C:\reports\north", id="literal-backslashes"),
    pytest.param("first\nsecond\t", id="line-break-and-tab"),
)


def send_json(client: Any, method: str, value: str) -> Any:
    if method == "mset":
        return client.json.mset([("doc", "$", value)])
    if method == "arrinsert":
        return client.json.arrinsert("doc", "$", 0, value)
    return getattr(client.json, method)("doc", "$", value)


def build_transport(method: str, value: str) -> httpx.MockTransport:
    def respond(request: httpx.Request) -> httpx.Response:
        command = json.loads(request.content)
        assert command[0] == f"JSON.{method.upper()}"
        value_index = 4 if method == "arrinsert" else 3
        # The REST body wraps an array of command arguments. RedisJSON parses
        # the value argument separately as JSON; a valid REST body is not enough.
        assert json.loads(command[value_index]) == value
        result: Literal["OK"] | list[int]
        result = "OK" if method in {"set", "mset", "merge"} else [0]
        return httpx.Response(200, json={"result": result})

    return httpx.MockTransport(respond)


@pytest.mark.parametrize("method", METHODS)
@pytest.mark.parametrize("value", VALUES)
def test_sync_json_command_encodes_string(method: str, value: str) -> None:
    with (
        httpx.Client(transport=build_transport(method, value)) as transport_client,
        patch("upstash_redis.http.httpx.Client", return_value=transport_client),
        Redis(
            "https://redis.test", "fixture", rest_encoding=None, rest_retries=0
        ) as redis,
    ):
        send_json(redis, method, value)


@pytest.mark.asyncio
@pytest.mark.parametrize("method", METHODS)
@pytest.mark.parametrize("value", VALUES)
async def test_async_json_command_encodes_string(method: str, value: str) -> None:
    async with httpx.AsyncClient(
        transport=build_transport(method, value)
    ) as transport_client:
        with patch(
            "upstash_redis.http.httpx.AsyncClient", return_value=transport_client
        ):
            async with AsyncRedis(
                "https://redis.test", "fixture", rest_encoding=None, rest_retries=0
            ) as redis:
                await send_json(redis, method, value)
