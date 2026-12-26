from unittest.mock import Mock

import pytest

from upstash_redis import Redis


@pytest.mark.parametrize("key,member", [("INCR", "member"), ("key", "INCR")])
def test_zadd_incr_identifier_preserves_integer_reply(key, member):
    with Redis(url="https://example.com", token="token") as client:
        client._http.execute = Mock(return_value=1)
        result = client.zadd(key, {member: 2.5})
        assert type(result) is int


def test_zadd_increment_returns_float():
    with Redis(url="https://example.com", token="token") as client:
        client._http.execute = Mock(return_value="3.5")
        assert client.zadd("key", {"member": 2.5}, incr=True) == 3.5
