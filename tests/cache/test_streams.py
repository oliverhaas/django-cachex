"""Tests for stream operations."""

import asyncio
import time
from typing import TYPE_CHECKING

import pytest

from django_cachex.exceptions import NotSupportedError

if TYPE_CHECKING:
    from django_cachex.cache import RespCache


def _text(value: str | bytes) -> str:
    """Decode one field of an introspection reply.

    ``xinfo_*`` hands the driver's reply back untouched, so entry ids arrive
    as bytes on redis-py and valkey-py and as str on valkey-glide.
    """
    return value.decode() if isinstance(value, bytes) else value


def test_xadd_and_xlen(cache: RespCache):
    entry_id = cache.xadd("stream1", {"name": "Alice", "score": 100})
    assert isinstance(entry_id, str)
    assert "-" in entry_id
    assert cache.xlen("stream1") == 1

    cache.xadd("stream1", {"name": "Bob", "score": 200})
    assert cache.xlen("stream1") == 2


def test_xadd_with_maxlen(cache: RespCache):
    for i in range(10):
        cache.xadd("stream_maxlen", {"i": i}, maxlen=5, approximate=False)
    assert cache.xlen("stream_maxlen") == 5


def test_xrange(cache: RespCache):
    cache.xadd("stream_range", {"a": 1})
    cache.xadd("stream_range", {"b": 2})
    cache.xadd("stream_range", {"c": 3})

    entries = cache.xrange("stream_range")
    assert len(entries) == 3
    # Each entry is (entry_id, fields_dict)
    assert entries[0][1]["a"] == 1
    assert entries[1][1]["b"] == 2
    assert entries[2][1]["c"] == 3


def test_xrange_with_count(cache: RespCache):
    for i in range(5):
        cache.xadd("stream_range_cnt", {"i": i})

    entries = cache.xrange("stream_range_cnt", count=2)
    assert len(entries) == 2


def test_xrevrange(cache: RespCache):
    cache.xadd("stream_revrange", {"a": 1})
    cache.xadd("stream_revrange", {"b": 2})
    cache.xadd("stream_revrange", {"c": 3})

    entries = cache.xrevrange("stream_revrange")
    assert len(entries) == 3
    assert entries[0][1]["c"] == 3
    assert entries[2][1]["a"] == 1


def test_xdel(cache: RespCache):
    eid = cache.xadd("stream_del", {"data": "test"})
    assert cache.xlen("stream_del") == 1
    deleted = cache.xdel("stream_del", eid)
    assert deleted == 1


def test_xtrim(cache: RespCache):
    for i in range(10):
        cache.xadd("stream_trim", {"i": i})
    trimmed = cache.xtrim("stream_trim", maxlen=3, approximate=False)
    assert trimmed == 7
    assert cache.xlen("stream_trim") == 3


def test_xread(cache: RespCache):
    cache.xadd("stream_read", {"a": 1})
    cache.xadd("stream_read", {"b": 2})

    result = cache.xread({"stream_read": "0-0"}, count=10)
    assert result is not None
    # result keys must be the original user key, not the prefixed Redis key
    assert "stream_read" in result
    assert len(result["stream_read"]) == 2


def test_xinfo_stream(cache: RespCache):
    first = cache.xadd("stream_info", {"data": "test"})
    last = cache.xadd("stream_info", {"data": "test2"})

    info = cache.xinfo_stream("stream_info")
    assert info["length"] == 2
    for entry, entry_id, value in (("first-entry", first, "test"), ("last-entry", last, "test2")):
        assert _text(info[entry][0]) == entry_id
        assert info[entry][1] == {b"data": cache.encode(value)}

    full = cache.xinfo_stream("stream_info", full=True)
    assert [_text(entry_id) for entry_id in full["entries"]] == [first, last]
    assert list(full["entries"].values()) == [{b"data": cache.encode("test")}, {b"data": cache.encode("test2")}]


def test_xinfo_groups_empty(cache: RespCache):
    cache.xadd("stream_info_groups", {"data": "test"})

    groups = cache.xinfo_groups("stream_info_groups")
    assert groups == []


def test_xgroup_create_and_destroy(cache: RespCache):
    cache.xadd("stream_grp", {"data": "test"})

    result = cache.xgroup_create("stream_grp", "mygroup", entry_id="0")
    assert result is True

    groups = cache.xinfo_groups("stream_grp")
    assert len(groups) == 1

    destroyed = cache.xgroup_destroy("stream_grp", "mygroup")
    assert destroyed == 1


def test_xgroup_create_mkstream(cache: RespCache):
    result = cache.xgroup_create("stream_grp_mk", "mygroup", entry_id="$", mkstream=True)
    assert result is True
    assert cache.xlen("stream_grp_mk") == 0


def test_xreadgroup(cache: RespCache):
    cache.xadd("stream_rg", {"msg": "hello"})
    cache.xadd("stream_rg", {"msg": "world"})
    cache.xgroup_create("stream_rg", "readers", entry_id="0")

    result = cache.xreadgroup("readers", "consumer1", {"stream_rg": ">"}, count=10)
    assert result is not None
    # result keys must be the original user key, not the prefixed Redis key
    assert "stream_rg" in result
    assert len(result["stream_rg"]) == 2


def test_xreadgroup_history_returns_a_deleted_entry_with_no_fields(cache: RespCache):
    gone = cache.xadd("stream_rg_nil", {"msg": "gone"})
    kept = cache.xadd("stream_rg_nil", {"msg": "kept"})
    cache.xgroup_create("stream_rg_nil", "readers", entry_id="0")
    cache.xreadgroup("readers", "consumer1", {"stream_rg_nil": ">"})
    cache.xdel("stream_rg_nil", gone)

    result = cache.xreadgroup("readers", "consumer1", {"stream_rg_nil": "0"})
    assert result == {"stream_rg_nil": [(gone, {}), (kept, {"msg": "kept"})]}


def test_xack(cache: RespCache):
    eid = cache.xadd("stream_ack", {"msg": "test"})
    cache.xgroup_create("stream_ack", "ack_grp", entry_id="0")
    cache.xreadgroup("ack_grp", "consumer1", {"stream_ack": ">"})

    acked = cache.xack("stream_ack", "ack_grp", eid)
    assert acked == 1


def test_xpending_summary(cache: RespCache):
    cache.xadd("stream_pend", {"msg": "test"})
    cache.xgroup_create("stream_pend", "pend_grp", entry_id="0")
    cache.xreadgroup("pend_grp", "consumer1", {"stream_pend": ">"})

    pending = cache.xpending("stream_pend", "pend_grp")
    assert pending["pending"] == 1
    assert [c["name"] for c in pending["consumers"]] == ["consumer1"]


def test_xgroup_setid(cache: RespCache):
    cache.xadd("stream_setid", {"data": "test"})
    cache.xgroup_create("stream_setid", "setid_grp", entry_id="0")
    result = cache.xgroup_setid("stream_setid", "setid_grp", "$")
    assert result is True


def test_xgroup_delconsumer(cache: RespCache):
    cache.xadd("stream_delc", {"data": "test"})
    cache.xgroup_create("stream_delc", "delc_grp", entry_id="0")
    cache.xreadgroup("delc_grp", "consumer1", {"stream_delc": ">"})

    result = cache.xgroup_delconsumer("stream_delc", "delc_grp", "consumer1")
    assert result == 1
    assert cache.xinfo_consumers("stream_delc", "delc_grp") == []


def test_xinfo_consumers(cache: RespCache):
    cache.xadd("stream_infoc", {"data": "test"})
    cache.xgroup_create("stream_infoc", "infoc_grp", entry_id="0")
    cache.xreadgroup("infoc_grp", "consumer1", {"stream_infoc": ">"})

    consumers = cache.xinfo_consumers("stream_infoc", "infoc_grp")
    assert len(consumers) == 1


def test_xclaim(cache: RespCache):
    eid = cache.xadd("stream_claim", {"msg": "claimable"})
    cache.xgroup_create("stream_claim", "claim_grp", entry_id="0")
    cache.xreadgroup("claim_grp", "consumer1", {"stream_claim": ">"})

    # Small delay so the message has some idle time
    time.sleep(0.01)
    claimed = cache.xclaim("stream_claim", "claim_grp", "consumer2", 0, [eid])
    assert len(claimed) == 1
    assert claimed[0][0] == eid


def test_xclaim_justid(cache: RespCache):
    eid = cache.xadd("stream_claim_jid", {"msg": "claimable"})
    cache.xgroup_create("stream_claim_jid", "claim_jid_grp", entry_id="0")
    cache.xreadgroup("claim_jid_grp", "consumer1", {"stream_claim_jid": ">"})

    time.sleep(0.01)
    claimed = cache.xclaim("stream_claim_jid", "claim_jid_grp", "consumer2", 0, [eid], justid=True)
    assert eid in claimed


def test_xautoclaim(cache: RespCache):
    cache.xadd("stream_autoclaim", {"msg": "auto"})
    cache.xgroup_create("stream_autoclaim", "auto_grp", entry_id="0")
    cache.xreadgroup("auto_grp", "consumer1", {"stream_autoclaim": ">"})

    time.sleep(0.01)
    next_id, claimed, _deleted = cache.xautoclaim("stream_autoclaim", "auto_grp", "consumer2", 0)
    assert isinstance(next_id, str)
    assert len(claimed) >= 1


def test_xautoclaim_justid(cache: RespCache, client_class: str, resp_adapter: str):
    eid = cache.xadd("stream_autoclaim_jid", {"msg": "auto"})
    cache.xgroup_create("stream_autoclaim_jid", "ac_jid_grp", entry_id="0")
    cache.xreadgroup("ac_jid_grp", "consumer1", {"stream_autoclaim_jid": ">"})

    time.sleep(0.01)
    if client_class == "cluster" and resp_adapter != "valkey-glide":
        with pytest.raises(NotSupportedError, match=r"xautoclaim\(justid=True\)"):
            cache.xautoclaim("stream_autoclaim_jid", "ac_jid_grp", "consumer2", 0, justid=True)
        return
    _next_id, claimed, _deleted = cache.xautoclaim(
        "stream_autoclaim_jid",
        "ac_jid_grp",
        "consumer2",
        0,
        justid=True,
    )
    assert isinstance(claimed, list)
    assert eid in claimed


def test_xpending_range(cache: RespCache):
    cache.xadd("stream_pend_range", {"msg": "test"})
    cache.xgroup_create("stream_pend_range", "pr_grp", entry_id="0")
    cache.xreadgroup("pr_grp", "consumer1", {"stream_pend_range": ">"})

    result = cache.xpending("stream_pend_range", "pr_grp", start="-", end="+", count=10)
    assert isinstance(result, list)
    assert len(result) == 1


@pytest.mark.asyncio
async def test_axadd_and_axlen(cache: RespCache):
    entry_id = await cache.axadd("astream1", {"name": "Alice", "score": 100})
    assert isinstance(entry_id, str)
    assert "-" in entry_id
    assert await cache.axlen("astream1") == 1

    await cache.axadd("astream1", {"name": "Bob", "score": 200})
    assert await cache.axlen("astream1") == 2


@pytest.mark.asyncio
async def test_axadd_with_maxlen(cache: RespCache):
    for i in range(10):
        await cache.axadd("astream_maxlen", {"i": i}, maxlen=5, approximate=False)
    assert await cache.axlen("astream_maxlen") == 5


@pytest.mark.asyncio
async def test_axrange(cache: RespCache):
    await cache.axadd("astream_range", {"a": 1})
    await cache.axadd("astream_range", {"b": 2})
    await cache.axadd("astream_range", {"c": 3})

    entries = await cache.axrange("astream_range")
    assert len(entries) == 3
    assert entries[0][1]["a"] == 1
    assert entries[1][1]["b"] == 2
    assert entries[2][1]["c"] == 3


@pytest.mark.asyncio
async def test_axrange_with_count(cache: RespCache):
    for i in range(5):
        await cache.axadd("astream_range_cnt", {"i": i})

    entries = await cache.axrange("astream_range_cnt", count=2)
    assert len(entries) == 2


@pytest.mark.asyncio
async def test_axrevrange(cache: RespCache):
    await cache.axadd("astream_revrange", {"a": 1})
    await cache.axadd("astream_revrange", {"b": 2})
    await cache.axadd("astream_revrange", {"c": 3})

    entries = await cache.axrevrange("astream_revrange")
    assert len(entries) == 3
    assert entries[0][1]["c"] == 3
    assert entries[2][1]["a"] == 1


@pytest.mark.asyncio
async def test_axadd_without_fields_is_rejected(cache: RespCache):
    with pytest.raises(ValueError, match="at least one field/value pair"):
        await cache.axadd("aempty_stream", {})
    assert await cache.axlen("aempty_stream") == 0


@pytest.mark.asyncio
async def test_axdel(cache: RespCache):
    eid = await cache.axadd("astream_del", {"data": "test"})
    assert await cache.axlen("astream_del") == 1
    deleted = await cache.axdel("astream_del", eid)
    assert deleted == 1


@pytest.mark.asyncio
async def test_axtrim(cache: RespCache):
    for i in range(10):
        await cache.axadd("astream_trim", {"i": i})
    trimmed = await cache.axtrim("astream_trim", maxlen=3, approximate=False)
    assert trimmed == 7
    assert await cache.axlen("astream_trim") == 3


@pytest.mark.asyncio
async def test_axread(cache: RespCache):
    await cache.axadd("astream_read", {"a": 1})
    await cache.axadd("astream_read", {"b": 2})

    result = await cache.axread({"astream_read": "0-0"}, count=10)
    assert result is not None
    # result keys must be the original user key, not the prefixed Redis key
    assert "astream_read" in result
    assert len(result["astream_read"]) == 2


@pytest.mark.asyncio
async def test_axinfo_stream(cache: RespCache):
    first = await cache.axadd("astream_info", {"data": "test"})
    last = await cache.axadd("astream_info", {"data": "test2"})

    info = await cache.axinfo_stream("astream_info")
    assert info["length"] == 2
    for entry, entry_id, value in (("first-entry", first, "test"), ("last-entry", last, "test2")):
        assert _text(info[entry][0]) == entry_id
        assert info[entry][1] == {b"data": cache.encode(value)}

    full = await cache.axinfo_stream("astream_info", full=True)
    assert [_text(entry_id) for entry_id in full["entries"]] == [first, last]
    assert list(full["entries"].values()) == [{b"data": cache.encode("test")}, {b"data": cache.encode("test2")}]


@pytest.mark.asyncio
async def test_axinfo_groups_empty(cache: RespCache):
    await cache.axadd("astream_info_groups", {"data": "test"})

    groups = await cache.axinfo_groups("astream_info_groups")
    assert groups == []


@pytest.mark.asyncio
async def test_axgroup_create_and_destroy(cache: RespCache):
    await cache.axadd("astream_grp", {"data": "test"})

    result = await cache.axgroup_create("astream_grp", "mygroup", entry_id="0")
    assert result is True

    groups = await cache.axinfo_groups("astream_grp")
    assert len(groups) == 1

    destroyed = await cache.axgroup_destroy("astream_grp", "mygroup")
    assert destroyed == 1


@pytest.mark.asyncio
async def test_axgroup_create_mkstream(cache: RespCache):
    result = await cache.axgroup_create("astream_grp_mk", "mygroup", entry_id="$", mkstream=True)
    assert result is True
    assert await cache.axlen("astream_grp_mk") == 0


@pytest.mark.asyncio
async def test_axreadgroup(cache: RespCache):
    await cache.axadd("astream_rg", {"msg": "hello"})
    await cache.axadd("astream_rg", {"msg": "world"})
    await cache.axgroup_create("astream_rg", "readers", entry_id="0")

    result = await cache.axreadgroup("readers", "consumer1", {"astream_rg": ">"}, count=10)
    assert result is not None
    # result keys must be the original user key, not the prefixed Redis key
    assert "astream_rg" in result
    assert len(result["astream_rg"]) == 2


@pytest.mark.asyncio
async def test_axack(cache: RespCache):
    eid = await cache.axadd("astream_ack", {"msg": "test"})
    await cache.axgroup_create("astream_ack", "ack_grp", entry_id="0")
    await cache.axreadgroup("ack_grp", "consumer1", {"astream_ack": ">"})

    acked = await cache.axack("astream_ack", "ack_grp", eid)
    assert acked == 1


@pytest.mark.asyncio
async def test_axpending_summary(cache: RespCache):
    await cache.axadd("astream_pend", {"msg": "test"})
    await cache.axgroup_create("astream_pend", "pend_grp", entry_id="0")
    await cache.axreadgroup("pend_grp", "consumer1", {"astream_pend": ">"})

    pending = await cache.axpending("astream_pend", "pend_grp")
    assert pending["pending"] == 1
    assert [c["name"] for c in pending["consumers"]] == ["consumer1"]


@pytest.mark.asyncio
async def test_axpending_range(cache: RespCache):
    await cache.axadd("astream_pend_range", {"msg": "test"})
    await cache.axgroup_create("astream_pend_range", "pr_grp", entry_id="0")
    await cache.axreadgroup("pr_grp", "consumer1", {"astream_pend_range": ">"})

    result = await cache.axpending("astream_pend_range", "pr_grp", start="-", end="+", count=10)
    assert isinstance(result, list)
    assert len(result) == 1


@pytest.mark.asyncio
async def test_axgroup_setid(cache: RespCache):
    await cache.axadd("astream_setid", {"data": "test"})
    await cache.axgroup_create("astream_setid", "setid_grp", entry_id="0")
    result = await cache.axgroup_setid("astream_setid", "setid_grp", "$")
    assert result is True


@pytest.mark.asyncio
async def test_axgroup_delconsumer(cache: RespCache):
    await cache.axadd("astream_delc", {"data": "test"})
    await cache.axgroup_create("astream_delc", "delc_grp", entry_id="0")
    await cache.axreadgroup("delc_grp", "consumer1", {"astream_delc": ">"})

    result = await cache.axgroup_delconsumer("astream_delc", "delc_grp", "consumer1")
    assert result == 1
    assert await cache.axinfo_consumers("astream_delc", "delc_grp") == []


@pytest.mark.asyncio
async def test_axinfo_consumers(cache: RespCache):
    await cache.axadd("astream_infoc", {"data": "test"})
    await cache.axgroup_create("astream_infoc", "infoc_grp", entry_id="0")
    await cache.axreadgroup("infoc_grp", "consumer1", {"astream_infoc": ">"})

    consumers = await cache.axinfo_consumers("astream_infoc", "infoc_grp")
    assert len(consumers) == 1


@pytest.mark.asyncio
async def test_axclaim(cache: RespCache):
    eid = await cache.axadd("astream_claim", {"msg": "claimable"})
    await cache.axgroup_create("astream_claim", "claim_grp", entry_id="0")
    await cache.axreadgroup("claim_grp", "consumer1", {"astream_claim": ">"})

    await asyncio.sleep(0.01)
    claimed = await cache.axclaim("astream_claim", "claim_grp", "consumer2", 0, [eid])
    assert len(claimed) == 1
    assert claimed[0][0] == eid


@pytest.mark.asyncio
async def test_axclaim_justid(cache: RespCache):
    eid = await cache.axadd("astream_claim_jid", {"msg": "claimable"})
    await cache.axgroup_create("astream_claim_jid", "claim_jid_grp", entry_id="0")
    await cache.axreadgroup("claim_jid_grp", "consumer1", {"astream_claim_jid": ">"})

    await asyncio.sleep(0.01)
    claimed = await cache.axclaim("astream_claim_jid", "claim_jid_grp", "consumer2", 0, [eid], justid=True)
    assert eid in claimed


@pytest.mark.asyncio
async def test_axautoclaim(cache: RespCache):
    await cache.axadd("astream_autoclaim", {"msg": "auto"})
    await cache.axgroup_create("astream_autoclaim", "auto_grp", entry_id="0")
    await cache.axreadgroup("auto_grp", "consumer1", {"astream_autoclaim": ">"})

    await asyncio.sleep(0.01)
    next_id, claimed, _deleted = await cache.axautoclaim("astream_autoclaim", "auto_grp", "consumer2", 0)
    assert isinstance(next_id, str)
    assert len(claimed) >= 1


@pytest.mark.asyncio
async def test_axautoclaim_justid(cache: RespCache, client_class: str, resp_adapter: str):
    eid = await cache.axadd("astream_autoclaim_jid", {"msg": "auto"})
    await cache.axgroup_create("astream_autoclaim_jid", "ac_jid_grp", entry_id="0")
    await cache.axreadgroup("ac_jid_grp", "consumer1", {"astream_autoclaim_jid": ">"})

    await asyncio.sleep(0.01)
    if client_class == "cluster" and resp_adapter != "valkey-glide":
        with pytest.raises(NotSupportedError, match=r"xautoclaim\(justid=True\)"):
            await cache.axautoclaim("astream_autoclaim_jid", "ac_jid_grp", "consumer2", 0, justid=True)
        return
    _next_id, claimed, _deleted = await cache.axautoclaim(
        "astream_autoclaim_jid",
        "ac_jid_grp",
        "consumer2",
        0,
        justid=True,
    )
    assert isinstance(claimed, list)
    assert eid in claimed


def test_xadd_without_fields_is_rejected(cache: RespCache):
    with pytest.raises(ValueError, match="at least one field/value pair"):
        cache.xadd("empty_stream", {})
    assert cache.xlen("empty_stream") == 0


# A call with no entry ids answers locally instead of sending an invalid command.
def test_xdel_without_ids(cache: RespCache):
    cache.xadd("empty_stream", {"a": 1})
    assert cache.xdel("empty_stream") == 0
    assert cache.xlen("empty_stream") == 1


def test_xack_without_ids(cache: RespCache):
    cache.xadd("empty_stream", {"a": 1})
    cache.xgroup_create("empty_stream", "grp", entry_id="0")
    assert cache.xack("empty_stream", "grp") == 0


@pytest.mark.asyncio
async def test_axdel_without_ids(cache: RespCache):
    await cache.axadd("aempty_stream", {"a": 1})
    assert await cache.axdel("aempty_stream") == 0
    assert await cache.axlen("aempty_stream") == 1


@pytest.mark.asyncio
async def test_axack_without_ids(cache: RespCache):
    await cache.axadd("aempty_stream", {"a": 1})
    await cache.axgroup_create("aempty_stream", "grp", entry_id="0")
    assert await cache.axack("aempty_stream", "grp") == 0


def test_xread_that_times_out_returns_an_empty_dict(cache: RespCache):
    assert cache.xread({"stream_timed_out": "$"}, block=10) == {}
    with cache.pipeline() as pipe:
        pipe.xread({"stream_timed_out": "$"}, block=10)
        assert pipe.execute() == [{}]


@pytest.mark.asyncio
async def test_axread_that_times_out_returns_an_empty_dict(cache: RespCache):
    assert await cache.axread({"astream_timed_out": "$"}, block=10) == {}


@pytest.mark.asyncio
async def test_xread_returns_an_undecodable_stream_under_the_name_scan_returns(cache: RespCache):
    entry_id = cache.adapter.xadd(cache.make_key("{xrbad}").encode() + b"\xff", {"msg": cache.encode("hello")})
    expected = {"{xrbad}\udcff": [(entry_id, {"msg": "hello"})]}

    assert cache.xread({"{xrbad}\udcff": "0"}) == expected
    assert await cache.axread({"{xrbad}\udcff": "0"}) == expected
    with cache.pipeline() as pipe:
        pipe.xread({"{xrbad}\udcff": "0"})
        assert pipe.execute() == [expected]


@pytest.mark.asyncio
async def test_xreadgroup_returns_an_undecodable_stream_under_the_name_scan_returns(cache: RespCache):
    raw_key = cache.make_key("{xgbad}").encode() + b"\xff"
    entry_id = cache.adapter.xadd(raw_key, {"msg": cache.encode("hello")})
    cache.adapter.xgroup_create(raw_key, "readers", "0")
    expected = {"{xgbad}\udcff": [(entry_id, {"msg": "hello"})]}

    assert cache.xreadgroup("readers", "first", {"{xgbad}\udcff": ">"}) == expected
    assert await cache.axreadgroup("readers", "first", {"{xgbad}\udcff": "0"}) == expected
    with cache.pipeline() as pipe:
        pipe.xreadgroup("readers", "first", {"{xgbad}\udcff": "0"})
        assert pipe.execute() == [expected]


@pytest.mark.asyncio
async def test_stream_reads_return_an_undecodable_field_name_surrogate_escaped(cache: RespCache):
    entry_id = cache.xadd("stream_bad_field", {b"f\xff": "v"})
    cache.xgroup_create("stream_bad_field", "readers", entry_id="0")
    expected = [(entry_id, {"f\udcff": "v"})]

    assert cache.xrange("stream_bad_field") == expected
    assert await cache.axrange("stream_bad_field") == expected
    assert cache.xread({"stream_bad_field": "0"}) == {"stream_bad_field": expected}
    assert cache.xreadgroup("readers", "first", {"stream_bad_field": ">"}) == {"stream_bad_field": expected}
    assert await cache.axreadgroup("readers", "first", {"stream_bad_field": "0"}) == {"stream_bad_field": expected}
    with cache.pipeline() as pipe:
        pipe.xrange("stream_bad_field")
        pipe.xreadgroup("readers", "first", {"stream_bad_field": "0"})
        assert pipe.execute() == [expected, {"stream_bad_field": expected}]


@pytest.mark.asyncio
async def test_xpending_returns_entry_ids_and_consumer_names_as_str(cache: RespCache):
    entry_id = cache.xadd("stream_pend_str", {"msg": "test"})
    cache.xgroup_create("stream_pend_str", "grp", entry_id="0")
    cache.xreadgroup("grp", "c1", {"stream_pend_str": ">"})
    summary = {"pending": 1, "min": entry_id, "max": entry_id, "consumers": [{"name": "c1", "pending": 1}]}
    with cache.pipeline() as pipe:
        pipe.xpending("stream_pend_str", "grp")
        pipe.xpending("stream_pend_str", "grp", count=10)
        pipe_results = pipe.execute()

    rows = [
        cache.xpending("stream_pend_str", "grp", count=10)[0],
        (await cache.axpending("stream_pend_str", "grp", count=10))[0],
        pipe_results[1][0],
    ]
    assert cache.xpending("stream_pend_str", "grp") == summary
    assert await cache.axpending("stream_pend_str", "grp") == summary
    assert pipe_results[0] == summary
    assert [(row["message_id"], row["consumer"]) for row in rows] == [(entry_id, "c1")] * 3
