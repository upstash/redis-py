from json import loads
from typing import Any, Callable, Dict, List, Optional, Tuple, Union

from upstash_redis.commands import SearchIndexCommands, VectorIndexCommands
from upstash_redis.search import (
    deserialize_aggregate_response,
    deserialize_describe_response,
    deserialize_query_response,
    CountResult,
)
from upstash_redis.typing import RESTResultT
from upstash_redis.utils import GeoSearchResult
from upstash_redis.vector import (
    deserialize_vector,
    deserialize_vector_info_response,
    deserialize_vector_query_response,
)


def to_dict(res: List, _, __) -> Dict:
    """
    Convert a list that contains ungrouped pairs as consecutive elements (usually field-value or similar) into a dict.
    """

    return {res[i]: res[i + 1] for i in range(0, len(res), 2)}


def format_geopos(
    res: List[Optional[List[str]]], _, __
) -> List[Union[Tuple[float, float], None]]:
    return [
        (float(member[0]), float(member[1])) if isinstance(member, List) else None
        for member in res
    ]


def format_geo_search_response(
    res: List[List[Union[str, List[str]]]],
    with_distance: bool,
    with_hash: bool,
    with_coordinates: bool,
) -> List[GeoSearchResult]:
    """
    Format the raw output given by some Geo commands, usually the ones that return properties of members,
    when additional properties are requested.

    They generally return, if requested, in order:
     - the distance (float)
     - the hash (int)
     - the coordinates as:
        - the longitude
        - the latitude

    All represented as strings
    """

    results: List[GeoSearchResult] = []

    # (metin): mypy has trouble narrowing down the types in this function.
    # We can use typing.cast(str, xxx) to force it manually narrow
    # down the types, but I don't like the idea of calling a function
    # that has a runtime cost to just please the type checker. Until
    # there is a better way of doing it, I wil just ignore the errors.

    for member in res:
        result = GeoSearchResult(member[0])  # type: ignore[arg-type]

        if with_distance:
            result.distance = float(member[1])  # type: ignore[arg-type]

            if with_hash:
                result.hash = int(member[2])  # type: ignore[arg-type]

                if with_coordinates:
                    result.longitude = float(member[3][0])  # type: ignore[arg-type]
                    result.latitude = float(member[3][1])  # type: ignore[arg-type]

            elif with_coordinates:
                result.longitude = float(member[2][0])  # type: ignore[arg-type]
                result.latitude = float(member[2][1])  # type: ignore[arg-type]

        elif with_hash:
            result.hash = int(member[1])  # type: ignore[arg-type]

            if with_coordinates:
                result.longitude = float(member[2][0])  # type: ignore[arg-type]
                result.latitude = float(member[2][1])  # type: ignore[arg-type]

        elif with_coordinates:
            result.longitude = float(member[1][0])  # type: ignore[arg-type]
            result.latitude = float(member[1][1])  # type: ignore[arg-type]

        results.append(result)

    return results


def format_time(res: List[str], _, __) -> Tuple[int, int]:
    return int(res[0]), int(res[1])


def format_sorted_set_response(res: List[str], _, __) -> List[Tuple[str, float]]:
    """
    Format the raw output given by Sorted Set commands, usually the ones that return the member-score
    pairs of Sorted Sets.
    """
    it = iter(res)
    return list(zip(it, map(float, it)))


def to_optional_float_list(res: List[Optional[str]], _, __) -> List[Optional[float]]:
    """
    Format a list of strings representing floats or None values.
    """

    return [float(value) if value is not None else None for value in res]


def format_set(res, command, _):
    options = command[3:]

    if "GET" in options:
        return res
    return res == "OK"


def string_to_json(res, _, __):
    if res is None:
        return None

    return loads(res)


def to_json_list(res, command, client):
    return [string_to_json(value, command, client) for value in res]


def ok_to_bool(res, _, __):
    return res == "OK"


def to_bool(res, _, __):
    return bool(res)


def to_bool_list(res, _, __):
    return list(map(bool, res))


def to_optional_bool_list(res, _, __):
    return [bool(value) if value is not None else None for value in res]


def to_optional_float(res, _, __):
    if res is None:
        return None

    return float(res)


def to_float(res, _, __):
    return float(res)


def format_scan(res, _, __):
    return int(res[0]), res[1]


def format_hscan(res, _, client):
    return int(res[0]), to_dict(res[1], None, client)


def format_zscan(res, _, client):
    return int(res[0]), format_sorted_set_response(res[1], None, client)


def format_zscore(res, _, __):
    return float(res) if res is not None else res


def format_search(res, command, _):
    if not isinstance(res, list):
        return res

    name = command[0]
    if name == "GEOSEARCH":
        shape = 4 if str(command[2]).upper() == "FROMMEMBER" else 5
        options_start = shape + (4 if str(command[shape]).upper() == "BYBOX" else 3)
    elif name in {"GEORADIUSBYMEMBER", "GEORADIUSBYMEMBER_RO"}:
        options_start = 5
    else:
        options_start = 6

    options = {str(option).upper() for option in command[options_start:]}
    withdist = "WITHDIST" in options
    withhash = "WITHHASH" in options
    withcoord = "WITHCOORD" in options
    if withdist or withhash or withcoord:
        return format_geo_search_response(res, withdist, withhash, withcoord)
    return res


def format_hrandfield(res, command, client):
    with_values = "WITHVALUES" in command
    if with_values:
        return to_dict(res, command, client)

    return res


def format_zadd(res, command, _):
    incr = "INCR" in command
    if incr:
        return float(res) if res is not None else res

    return res


def format_sorted_set_response_with_score(res, command, client):
    with_scores = "WITHSCORES" in command
    if with_scores:
        return format_sorted_set_response(res, command, client)

    return res


def format_xread_response(res, command, _):
    """Format XREAD/XREADGROUP response to convert stream entries."""
    if res is None:
        return []
    if not res:
        return res

    # Return as-is to maintain Redis-compatible format
    return res


def format_xrange_response(res, command, _):
    """Format XRANGE/XREVRANGE response to convert entries."""
    if not res:
        return res

    # Return as-is to maintain Redis-compatible format
    return res


def format_xpending_response(res, command, _):
    """Format XPENDING response."""
    # Return as-is to maintain Redis-compatible format
    return res


def format_search_query_response(res: Any, _, __):
    """Format SEARCH.QUERY response into structured results."""
    if not isinstance(res, list):
        return []
    return deserialize_query_response(res)


def format_search_describe_response(res: Any, _, __):
    """Format SEARCH.DESCRIBE response into index description."""
    if not isinstance(res, list) or len(res) == 0:
        return None
    return deserialize_describe_response(res)


def format_search_count_response(res: Any, _, __):
    """Format SEARCH.COUNT response."""
    return CountResult(count=res)


def format_search_create_response(res: Any, command: List[str], client: Any):
    """Format SEARCH.CREATE response by returning SearchIndexCommands instance."""
    # Extract index name from command (second parameter)
    index_name = command[1] if len(command) > 1 else None

    if index_name is None:
        return res

    return SearchIndexCommands(client, index_name)


def format_search_aggregate_response(res: Any, _, __):
    """Format SEARCH.AGGREGATE response into parsed aggregation results."""
    return deserialize_aggregate_response(res)


def format_search_alias_add_response(res: Any, _, __):
    """Format SEARCH.ALIASADD response. Returns 1 (created) or 2 (updated)."""
    return int(res)


def format_search_alias_del_response(res: Any, _, __):
    """Format SEARCH.ALIASDEL response. Returns 1 (deleted) or 0 (not found)."""
    return int(res)


def format_search_list_aliases_response(res: Any, _, __):
    """Format SEARCH.LISTALIASES response into {alias: index_name} dict."""
    if res == 0 or (isinstance(res, list) and len(res) == 0):
        return {}
    if not isinstance(res, list):
        return {}

    aliases: Dict[str, str] = {}
    for pair in res:
        if isinstance(pair, list) and len(pair) == 2:
            aliases[pair[0]] = pair[1]
    return aliases


def format_vector_create_response(res: Any, command: List[str], client: Any):
    """Format VECTOR.CREATE response by returning a VectorIndexCommands handle."""
    return VectorIndexCommands(client, command[1])


def format_vector_get_response(res: Any, _, __):
    """Format VECTOR.GET response into a list of floats, or None."""
    return deserialize_vector(res)


def format_vector_query_response(res: Any, _, __):
    """Format VECTOR.QUERY response into VectorQueryResult objects."""
    return deserialize_vector_query_response(res)


def format_vector_info_response(res: Any, _, __):
    """Format VECTOR.INFO response into a VectorIndexInfo, or None."""
    return deserialize_vector_info_response(res)


def to_int_index(res, _, __):
    """Array indexes above the signed 64-bit range come back as strings."""
    if isinstance(res, str):
        return int(res)
    return res


def format_array_pairs(res, _, __):
    """Format ARSCAN / ARGREP WITHVALUES [index, value] pairs into tuples."""
    if not isinstance(res, list):
        return res
    return [
        (int(item[0]), item[1]) if isinstance(item, list) else int(item) for item in res
    ]


def format_arop(res, _, __):
    """Format AROP into an int or float (SUM/MIN/MAX come back as strings), or None."""
    if res is None or isinstance(res, (int, float)):
        return res
    try:
        return int(res)
    except ValueError:
        return float(res)


def format_arinfo(res: List[Any], _, __) -> Dict[str, Any]:
    """Format ARINFO's flat reply into a dict with snake_case keys."""
    info: Dict[str, Any] = {}
    for i in range(0, len(res) - 1, 2):
        value = res[i + 1]
        if isinstance(value, str):
            try:
                value = int(value)
            except ValueError:
                try:
                    value = float(value)
                except ValueError:
                    pass
        info[str(res[i]).replace("-", "_")] = value
    return info


FORMATTERS: Dict[str, Callable] = {
    "ARSCAN": format_array_pairs,
    "ARGREP": format_array_pairs,
    "AROP": format_arop,
    "ARINFO": format_arinfo,
    "ARSEEK": to_bool,
    "ARINSERT": to_int_index,
    "ARRING": to_int_index,
    "ARNEXT": to_int_index,
    "ARLEN": to_int_index,
    "COPY": to_bool,
    "EXPIRE": to_bool,
    "EXPIREAT": to_bool,
    "PERSIST": to_bool,
    "PEXPIRE": to_bool,
    "PEXPIREAT": to_bool,
    "RENAME": ok_to_bool,
    "RENAMENX": to_bool,
    "SCAN": format_scan,
    "GEODIST": to_optional_float,
    "GEOPOS": format_geopos,
    "GEORADIUS": format_search,
    "GEORADIUS_RO": format_search,
    "GEORADIUSBYMEMBER": format_search,
    "GEORADIUSBYMEMBER_RO": format_search,
    "GEOSEARCH": format_search,
    "HEXISTS": to_bool,
    "HGETALL": to_dict,
    "HINCRBYFLOAT": to_float,
    "HRANDFIELD": format_hrandfield,
    "HSCAN": format_hscan,
    "HSETNX": to_bool,
    "JSON.ARRPOP": to_json_list,
    "JSON.GET": string_to_json,
    "JSON.MERGE": ok_to_bool,
    "JSON.MGET": to_json_list,
    "JSON.MSET": ok_to_bool,
    "JSON.NUMINCRBY": string_to_json,
    "JSON.NUMMULTBY": string_to_json,
    "JSON.SET": ok_to_bool,
    "JSON.TOGGLE": to_optional_bool_list,
    "PFADD": to_bool,
    "PFMERGE": ok_to_bool,
    "TIME": format_time,
    "SISMEMBER": to_bool,
    "SMISMEMBER": to_bool_list,
    "SMOVE": to_bool,
    "SSCAN": format_scan,
    "ZADD": format_zadd,
    "ZDIFF": format_sorted_set_response_with_score,
    "ZINCRBY": to_float,
    "ZINTER": format_sorted_set_response_with_score,
    "ZMSCORE": to_optional_float_list,
    "ZPOPMAX": format_sorted_set_response,
    "ZPOPMIN": format_sorted_set_response,
    "ZRANDMEMBER": format_sorted_set_response_with_score,
    "ZRANGE": format_sorted_set_response_with_score,
    "ZRANGEBYSCORE": format_sorted_set_response_with_score,
    "ZREVRANGE": format_sorted_set_response_with_score,
    "ZREVRANGEBYSCORE": format_sorted_set_response_with_score,
    "ZSCAN": format_zscan,
    "ZSCORE": format_zscore,
    "ZUNION": format_sorted_set_response_with_score,
    "INCRBYFLOAT": to_float,
    "PUBSUB NUMSUB": to_dict,
    "FLUSHALL": ok_to_bool,
    "FLUSHDB": ok_to_bool,
    "PSETEX": ok_to_bool,
    "SET": format_set,
    "SETEX": ok_to_bool,
    "SETNX": to_bool,
    "MSET": ok_to_bool,
    "MSETNX": to_bool,
    "HMSET": ok_to_bool,
    "LSET": ok_to_bool,
    "SCRIPT FLUSH": ok_to_bool,
    "SCRIPT EXISTS": to_bool_list,
    "XREAD": format_xread_response,
    "XREADGROUP": format_xread_response,
    "XRANGE": format_xrange_response,
    "XREVRANGE": format_xrange_response,
    "XPENDING": format_xpending_response,
    "XGROUP DESTROY": to_bool,
    "XGROUP CREATECONSUMER": to_bool,
    "SEARCH.CREATE": format_search_create_response,
    "VECTOR.CREATE": format_vector_create_response,
    "VECTOR.GET": format_vector_get_response,
    "VECTOR.QUERY": format_vector_query_response,
    "VECTOR.INFO": format_vector_info_response,
    "SEARCH.QUERY": format_search_query_response,
    "SEARCH.DESCRIBE": format_search_describe_response,
    "SEARCH.COUNT": format_search_count_response,
    "SEARCH.AGGREGATE": format_search_aggregate_response,
    "SEARCH.ALIASADD": format_search_alias_add_response,
    "SEARCH.ALIASDEL": format_search_alias_del_response,
    "SEARCH.LISTALIASES": format_search_list_aliases_response,
}


def cast_response(command: List[str], response: RESTResultT, client: Any):
    """
    Given a command and its response, casts the response using the `FORMATTERS`
    map

    :param command: Used to determine the formatting to apply
    :param response: Response to format
    :param client: Optional client instance for formatters that need to return client-dependent objects
    """

    # get main command
    main_command = command[0]
    if len(command) > 1 and main_command == "SCRIPT":
        main_command = f"{main_command} {command[1]}"

    # format response
    if main_command in FORMATTERS:
        return FORMATTERS[main_command](response, command, client)

    return response
