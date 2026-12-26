"""Random command sequences that every way of calling a cache must answer alike.

The server is the reference. ``CACHEX_FUZZ_EXAMPLES`` sets the number of sequences for a longer run.
Left out: random pops of several members, a pipelined ``set()`` returning True, ``zpopmin(count=0)`` on Redis 6.2.
"""

import asyncio
import os
from typing import TYPE_CHECKING, Any

import pytest
from django.core.cache import caches
from django.core.management import call_command
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from django_cachex.cache import DatabaseCache, LocMemCache
from django_cachex.exceptions import WrongTypeError
from django_cachex.types import KeyType

if TYPE_CHECKING:
    from collections.abc import Callable

    from django_cachex.cache import RespCache

type Command = tuple[str, tuple[Any, ...], dict[str, Any]]

EXAMPLES = int(os.environ.get("CACHEX_FUZZ_EXAMPLES", "150"))
fuzz = settings(
    max_examples=EXAMPLES,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow],
)
pytestmark = pytest.mark.parametrize("topology", ["default"], indirect=True)

KEYS = st.sampled_from(["k1", "k1", "k1", "k2"])
FIELDS = st.sampled_from(["f", "g", "", "é"])
MEMBERS = st.sampled_from([0, 1, 2, "a", "b", "1", "", None, 1.5, (1, 2), b"x"])
VALUES = MEMBERS | st.sampled_from([-1, 2**63 - 1, -(2**63), 2**63, [1], {"a": 1}, []])
ZMEMBERS = st.sampled_from(["a", "b", "c", "d"])
SCORES = st.sampled_from([0, 1, 2, -1, 1.5, -2.5, 1e17, float("inf"), float("-inf")])
BOUNDS = st.sampled_from([0, 1, 2, -1, 1.5, "-inf", "+inf", "2"])
INDEXES = st.integers(-4, 4)
AMOUNTS = st.sampled_from([0, 1, -5, 2**63 - 1, -(2**63), 2**63])
COUNTS = st.sampled_from([None, 0, 1, 2, 100])
TIMEOUTS = st.sampled_from([None, None, 1000, 5000, 0, -1])
WINDOW = st.sampled_from([{}, {"start": 0, "num": 1}, {"start": 1, "num": 2}, {"start": 1, "num": -1}])


def command(name: str, *args: st.SearchStrategy[Any], **kwargs: st.SearchStrategy[Any]) -> st.SearchStrategy[Command]:
    """Calls of ``name`` with these arguments; each keyword is there or not."""
    return st.tuples(st.just(name), st.tuples(*args), st.fixed_dictionaries({}, optional=kwargs))


def variadic(name: str, values: st.SearchStrategy[Any], *, max_size: int = 3) -> st.SearchStrategy[Command]:
    """Calls of ``name`` with a key and one to ``max_size`` values."""
    return st.tuples(KEYS, st.lists(values, min_size=1, max_size=max_size)).map(lambda a: (name, (a[0], *a[1]), {}))


def zset_flags() -> st.SearchStrategy[dict[str, bool]]:
    return st.sampled_from(
        [{}, {"nx": True}, {"xx": True}, {"gt": True}, {"lt": True}, {"ch": True}, {"gt": True, "ch": True}],
    )


_true = st.just(value=True)
STRINGS = [
    command("set", KEYS, VALUES, TIMEOUTS),
    command("set", KEYS, VALUES, TIMEOUTS, nx=_true),
    command("get", KEYS),
    command("delete", KEYS),
    command("has_key", KEYS),
    command("touch", KEYS, TIMEOUTS),
    command("ttl", KEYS),
    command("type", KEYS),
    command("persist", KEYS),
    command("expire", KEYS, st.sampled_from([1000, 5000, 0, -1])),
]
LISTS = [
    variadic("lpush", VALUES),
    variadic("rpush", VALUES),
    command("lpop", KEYS, count=COUNTS),
    command("rpop", KEYS, count=COUNTS),
    command("lrange", KEYS, INDEXES, INDEXES),
    command("lindex", KEYS, INDEXES),
    command("llen", KEYS),
    command("lpos", KEYS, MEMBERS, rank=st.sampled_from([1, 2, -1]), count=st.integers(0, 2), maxlen=st.integers(0, 3)),
    command("lrem", KEYS, st.integers(-2, 2), VALUES),
    command("ltrim", KEYS, INDEXES, INDEXES),
    command("lset", KEYS, INDEXES, VALUES),
    command("linsert", KEYS, st.sampled_from(["BEFORE", "AFTER"]), MEMBERS, VALUES),
]
SETS = [
    variadic("sadd", MEMBERS),
    variadic("srem", MEMBERS),
    variadic("smismember", MEMBERS),
    command("scard", KEYS),
    command("smembers", KEYS),
    command("sismember", KEYS, MEMBERS),
    command("spop", KEYS, st.sampled_from([0, 100])),
    command("sdiff", st.lists(KEYS, min_size=1, max_size=3)),
    command("sinter", st.lists(KEYS, min_size=1, max_size=3)),
    command("sunion", st.lists(KEYS, min_size=1, max_size=3)),
]
HASHES = [
    command("hset", KEYS, FIELDS, VALUES),
    st.tuples(
        st.just("hset"),
        st.tuples(KEYS),
        st.fixed_dictionaries({"mapping": st.dictionaries(FIELDS, VALUES, min_size=1)}),
    ),
    variadic("hdel", FIELDS),
    variadic("hmget", FIELDS),
    command("hget", KEYS, FIELDS),
    command("hgetall", KEYS),
    command("hlen", KEYS),
    command("hkeys", KEYS),
    command("hvals", KEYS),
    command("hexists", KEYS, FIELDS),
    command("hsetnx", KEYS, FIELDS, VALUES),
    command("hincrby", KEYS, FIELDS, amount=AMOUNTS),
]
ZSETS = [
    st.tuples(
        st.just("zadd"),
        st.tuples(KEYS, st.dictionaries(ZMEMBERS, SCORES, min_size=1, max_size=3)),
        zset_flags(),
    ),
    variadic("zrem", ZMEMBERS),
    variadic("zmscore", ZMEMBERS),
    command("zincrby", KEYS, SCORES, ZMEMBERS),
    command("zcard", KEYS),
    command("zcount", KEYS, BOUNDS, BOUNDS),
    command("zpopmin", KEYS, count=st.integers(1, 3)),
    command("zpopmax", KEYS, count=st.integers(1, 3)),
    command("zrange", KEYS, INDEXES, INDEXES, withscores=_true),
    command("zrevrange", KEYS, INDEXES, INDEXES, withscores=_true),
    st.tuples(st.sampled_from(["zrangebyscore", "zrevrangebyscore"]), st.tuples(KEYS, BOUNDS, BOUNDS), WINDOW),
    command("zrank", KEYS, ZMEMBERS),
    command("zrevrank", KEYS, ZMEMBERS),
    command("zscore", KEYS, ZMEMBERS),
    command("zremrangebyrank", KEYS, INDEXES, INDEXES),
    command("zremrangebyscore", KEYS, BOUNDS, BOUNDS),
]


def sequences(commands: list[st.SearchStrategy[Command]]) -> st.SearchStrategy[list[Command]]:
    part = st.lists(st.one_of(*commands, *STRINGS), max_size=12)
    return st.tuples(part, part, part).map(lambda parts: [command for part in parts for command in part])


SEQUENCES = st.sampled_from([LISTS, SETS, HASHES, ZSETS]).flatmap(sequences)


def canonical(value: Any) -> Any:
    """``value`` in a form that tells 1, 1.0 and True apart and ignores the order of sets and dicts."""
    if isinstance(value, (list, tuple)):
        return type(value).__name__, [canonical(item) for item in value]
    if isinstance(value, (set, frozenset)):
        return "set", sorted(repr(canonical(item)) for item in value)
    if isinstance(value, dict):
        return "dict", sorted((repr(canonical(k)), repr(canonical(v))) for k, v in value.items())
    return type(value).__name__, repr(value)


def error_kind(error: Exception) -> str:
    if isinstance(error, WrongTypeError):
        return "raised WrongTypeError"
    if isinstance(error, ValueError) or type(error).__name__ in {"ResponseError", "RequestError"}:
        return "raised an error"
    return f"raised {type(error).__name__}"


def outcome(cache: Any, command: Command) -> Any:
    """What the command returned, or the kind of error it raised."""
    name, args, kwargs = command
    try:
        return comparable(name, getattr(cache, name)(*args, **kwargs))
    except Exception as e:  # noqa: BLE001
        return error_kind(e)


def comparable(name: str, value: Any) -> Any:
    if name in {"hkeys", "hvals"}:
        value = sorted(value, key=repr)
    elif name == "ttl" and value:
        value = round(value, -2)
    return canonical(value)


_READS: dict[KeyType, Callable[[Any, str], Any]] = {
    KeyType.STRING: lambda cache, key: cache.get(key),
    KeyType.LIST: lambda cache, key: cache.lrange(key, 0, -1),
    KeyType.SET: lambda cache, key: cache.smembers(key),
    KeyType.HASH: lambda cache, key: cache.hgetall(key),
    KeyType.ZSET: lambda cache, key: cache.zrange(key, 0, -1, withscores=True),
}


def contents(cache: Any) -> dict[str, Any]:
    """Every key with its type, value and time to live."""
    return {
        key: (key_type, canonical(_READS[key_type](cache, key)), comparable("ttl", cache.ttl(key)))
        for key in ("k1", "k2")
        if (key_type := cache.type(key)) is not None
    }


@pytest.fixture(params=["locmem", "database"])
def emulated(request: pytest.FixtureRequest) -> LocMemCache | DatabaseCache:
    if request.param == "locmem":
        return LocMemCache("fuzz", {})
    request.getfixturevalue("db")
    call_command("createcachetable", "fuzz_cache")
    return DatabaseCache("fuzz_cache", {})


@fuzz
@given(commands=SEQUENCES)
def test_emulated_backend_answers_like_the_server(
    cache: RespCache,
    emulated: LocMemCache | DatabaseCache,
    commands: list[Command],
):
    cache.flush_db()
    emulated.clear()
    for command in commands:
        assert outcome(emulated, command) == outcome(cache, command), command
    assert contents(emulated) == contents(cache)


@fuzz
@given(commands=SEQUENCES, transaction=st.booleans())
def test_pipeline_answers_like_direct_calls(cache: RespCache, commands: list[Command], transaction: bool):
    piped = caches["with_prefix"]
    cache.flush_db()
    pipe = piped.pipeline(transaction=transaction)
    queued, expected = [], []
    for command in commands:
        if command[0] in {"has_key", "touch"}:
            continue
        name, args, kwargs = command
        direct = outcome(cache, command)
        try:
            getattr(pipe, name)(*args, **kwargs)
        except ValueError:
            assert direct == "raised an error", command
        else:
            queued.append(name)
            expected.append(direct)

    answers: Any
    try:
        results = pipe.execute()
    except Exception as e:  # noqa: BLE001
        answers = error_kind(e)
    else:
        answers = [
            direct if name == "set" and result is True and direct == canonical(None) else comparable(name, result)
            for name, result, direct in zip(queued, results, expected, strict=True)
        ]
    assert answers == next((direct for direct in expected if isinstance(direct, str)), expected)
    assert contents(piped) == contents(cache)


@fuzz
@given(commands=SEQUENCES)
def test_async_methods_answer_like_sync_ones(cache: RespCache, commands: list[Command]):
    other = caches["with_prefix"]
    cache.flush_db()

    async def run() -> list[Any]:
        try:
            return [await aoutcome(other, command) for command in commands]
        finally:
            await other.aclose()

    assert asyncio.run(run()) == [outcome(cache, command) for command in commands]
    assert contents(other) == contents(cache)


async def aoutcome(cache: Any, command: Command) -> Any:
    name, args, kwargs = command
    try:
        return comparable(name, await getattr(cache, f"a{name}")(*args, **kwargs))
    except Exception as e:  # noqa: BLE001
        return error_kind(e)
