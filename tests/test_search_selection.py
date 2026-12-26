from unittest.mock import Mock

import pytest

from upstash_redis import Redis


@pytest.mark.parametrize(
    "selection, suffix",
    [
        ({}, ["NOCONTENT"]),
        ({"title": False}, ["NOCONTENT"]),
        ({"title": True, "body": False}, ["SELECT", 1, "title"]),
        (None, []),
    ],
)
def test_search_selection(selection, suffix):
    with Redis(url="https://example.com", token="token") as client:
        client.execute = Mock(return_value=[])
        client.search.index("products").query(select=selection)
        client.execute.assert_called_once_with(
            ["SEARCH.QUERY", "products", "{}", *suffix]
        )
