from unittest.mock import Mock

import pytest

from upstash_redis import Redis


@pytest.mark.parametrize(
    "options, expected",
    [
        ({"persist": False}, ["GETEX", "key"]),
        ({"persist": False, "ex": 30}, ["GETEX", "key", "EX", 30]),
        ({"persist": True}, ["GETEX", "key", "PERSIST"]),
    ],
)
def test_getex_boolean_persist(options, expected):
    with Redis(url="https://example.com", token="token") as client:
        client.execute = Mock(return_value="value")
        assert client.getex("key", **options) == "value"
        client.execute.assert_called_once_with(expected)


def test_getex_rejects_persist_with_expiration():
    with Redis(url="https://example.com", token="token") as client:
        client.execute = Mock()
        with pytest.raises(Exception, match="Exactly one"):
            client.getex("key", persist=True, ex=30)
        client.execute.assert_not_called()
