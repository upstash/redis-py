import json

import pytest

from upstash_redis import Redis
from upstash_redis.http import _format_command


@pytest.mark.parametrize("value", ['a"b', "line\nbreak", "C:\\tmp", "\t"])
@pytest.mark.parametrize(
    "method, position",
    [
        ("set", 3),
        ("merge", 3),
        ("arrindex", 3),
        ("arrappend", 3),
        ("arrinsert", 4),
        ("mset", 3),
        ("strappend", 3),
    ],
)
def test_json_string_round_trip(method, position, value):
    with Redis(url="https://example.com", token="token") as client:
        pipeline = client.pipeline()
        if method == "mset":
            pipeline.json.mset([("key", "$", value)])
        elif method == "arrinsert":
            pipeline.json.arrinsert("key", "$", 0, value)
        else:
            getattr(pipeline.json, method)("key", "$", value)
        command = _format_command(pipeline._command_stack[0])
        assert json.loads(command[position]) == value
