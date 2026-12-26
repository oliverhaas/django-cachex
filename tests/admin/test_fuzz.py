"""Property-based tests for the admin: whatever a request holds, the answer is a page and not an error 500.

Set ``CACHEX_FUZZ_EXAMPLES`` for a longer local run.

The form values mostly name what ``fill()`` stores, so that the actions get past their first check.
"""

import os
from typing import TYPE_CHECKING, Any
from urllib.parse import urlencode

from django.core.cache import caches
from django.urls import reverse
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from django_cachex.admin.models import Key
from django_cachex.admin.views.key_detail import _POST_HANDLERS

if TYPE_CHECKING:
    from django.test import Client

    from django_cachex.cache import RespCache

EXAMPLES = settings(
    max_examples=int(os.environ.get("CACHEX_FUZZ_EXAMPLES", "150")),
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow],
)

KEY = "fuzz:key"
FIELDS = [
    "count",
    "entry_id",
    "field",
    "field_value",
    "index",
    "lrem_count",
    "maxlen",
    "member",
    "new_field",
    "new_member",
    "original_score",
    "original_sha1",
    "original_ttl",
    "pop_count",
    "score_value",
    "trim_start",
    "trim_stop",
    "ttl_value",
    "value",
    "zadd_gt",
    "zadd_lt",
    "zadd_nx",
    "zadd_xx",
]
TEXTS = st.one_of(
    st.sampled_from(["a", "a", "b", "1", "1", "1.0", "1-0", "on", "new"]),
    st.sampled_from(["", " ", "0", "-1", "nan", "inf", "9" * 25, "null", "true", "[1]", '{"a": 1}', "[", "\x00"]),
    st.text(max_size=8),
)
TYPES = ["string", "list", "set", "hash", "zset", "stream"]


def fill(cache: Any, key_type: str | None) -> None:
    match key_type:
        case "string":
            cache.set(KEY, {"a": 1})
        case "list":
            cache.rpush(KEY, "a", 1, "a")
        case "set":
            cache.sadd(KEY, "a", 1)
        case "hash":
            cache.hset(KEY, mapping={"a": 1, "b": "x"})
        case "zset":
            cache.zadd(KEY, {"a": 1, 1: 2.5})
        case "stream":
            cache.xadd(KEY, {"a": 1}, "1-0")


def key_url(alias: str) -> str:
    return reverse("admin:django_cachex_key_change", args=[Key.make_pk(alias, KEY)])


@EXAMPLES
@given(data=st.data())
def test_every_key_action_answers_with_a_message(admin_client: Client, test_cache: RespCache, data: st.DataObject):
    alias = data.draw(st.sampled_from(["default", "default", "local"]), label="alias")
    key_type = data.draw(st.sampled_from([None, *TYPES] if alias == "default" else [None, *TYPES[:-1]]), label="type")
    action = data.draw(st.sampled_from([*_POST_HANDLERS, "nonsense"]), label="action")
    form = data.draw(st.dictionaries(st.sampled_from(FIELDS), TEXTS, min_size=4), label="form")
    query = data.draw(st.dictionaries(st.sampled_from(["type", "page"]), st.sampled_from([*TYPES, "2"])), label="query")
    cache = caches[alias]
    cache.clear()
    fill(cache, key_type)

    response = admin_client.post(f"{key_url(alias)}?{urlencode(query)}", form | {"action": action}, follow=True)

    assert response.status_code == 200
    assert b'class="messagelist"' in response.content


@EXAMPLES
@given(data=st.data())
def test_every_page_takes_any_query_string(admin_client: Client, test_cache: RespCache, data: st.DataObject):
    alias = data.draw(st.sampled_from(["default", "local"]), label="alias")
    cache = caches[alias]
    cache.clear()
    fill(cache, data.draw(st.sampled_from(TYPES[:-1]), label="stored type"))
    url = data.draw(
        st.sampled_from(
            [
                key_url(alias),
                reverse("admin:django_cachex_key_changelist"),
                reverse("admin:django_cachex_key_add"),
                reverse("admin:django_cachex_cache_changelist"),
                reverse("admin:django_cachex_cache_change", args=[alias]),
            ],
        ),
        label="url",
    )
    values = st.one_of(TEXTS, st.sampled_from([*TYPES, "local", "*", "fuzz:[", "\\", "cachex", "limited", "2.-1"]))
    names = st.sampled_from(["cache", "count", "cursor", "help", "o", "p", "page", "q", "support", "type", "all"])
    query = data.draw(st.dictionaries(names, values), label="query")

    response = admin_client.get(url, query_params=query, follow=True)

    assert response.status_code == 200
