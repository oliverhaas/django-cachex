"""Random values through every serializer and compressor, and damaged payloads through every decoder.

``CACHEX_FUZZ_EXAMPLES`` sets the number of values per test, for a longer local run.
"""

import importlib.util
import math
import os
from contextlib import suppress
from typing import Any

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from django_cachex.exceptions import CompressorError, SerializerError
from tests.cache.support import make_cache
from tests.fixtures.cache import COMPRESSORS

EXAMPLES = int(os.environ.get("CACHEX_FUZZ_EXAMPLES", "60"))
fuzz = settings(
    max_examples=EXAMPLES,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow],
)

INT64 = st.integers(-(2**63), 2**63 - 1)
SCALARS = st.none() | st.booleans() | INT64 | st.floats(allow_nan=False, allow_infinity=False) | st.text(max_size=12)


def nested(leaves: st.SearchStrategy[Any], keys: st.SearchStrategy[Any]) -> st.SearchStrategy[Any]:
    return st.recursive(
        leaves,
        lambda inner: st.lists(inner, max_size=4) | st.dictionaries(keys, inner, max_size=4),
        max_leaves=12,
    )


JSON_VALUES = nested(SCALARS, st.text(max_size=5))
MSGPACK_VALUES = nested(SCALARS | st.binary(max_size=400), st.text(max_size=5) | INT64)
PICKLE_VALUES = nested(
    SCALARS
    | st.integers()
    | st.binary(max_size=400)
    | st.datetimes()
    | st.decimals(allow_nan=False)
    | st.tuples(SCALARS, SCALARS),
    st.text(max_size=5) | st.integers(),
)
VALUES = {
    "pickle.PickleSerializer": PICKLE_VALUES,
    "json.JsonSerializer": JSON_VALUES,
    "orjson.OrjsonSerializer": JSON_VALUES,
    "msgpack.MsgpackSerializer": MSGPACK_VALUES,
    "ormsgpack.OrmsgpackSerializer": MSGPACK_VALUES,
}


@pytest.fixture(params=VALUES)
def serializer(request: pytest.FixtureRequest) -> str:
    if request.param.startswith("orjson") and importlib.util.find_spec("orjson") is None:
        pytest.skip("orjson not installed")
    return request.param


@pytest.fixture(params=COMPRESSORS)
def codec(request: pytest.FixtureRequest, serializer: str) -> Any:
    options: dict[str, Any] = {"serializer": f"django_cachex.serializers.{serializer}"}
    if request.param is not None:
        options["compressor"] = COMPRESSORS[request.param]
    return make_cache(**options)


def identical(a: Any, b: Any) -> bool:
    """Equality that also tells 1, 1.0 and True, and 0.0 and -0.0, apart."""
    if type(a) is not type(b):
        return False
    if isinstance(a, float):
        return a == b and math.copysign(1, a) == math.copysign(1, b)
    if isinstance(a, (list, tuple)):
        return len(a) == len(b) and all(map(identical, a, b, strict=True))
    if isinstance(a, dict):
        return a.keys() == b.keys() and all(identical(value, b[key]) for key, value in a.items())
    return a == b


@fuzz
@given(data=st.data())
def test_a_value_survives_the_round_trip(codec: Any, serializer: str, data: st.DataObject):
    value = data.draw(VALUES[serializer])
    encoded = codec.encode(value)
    stored = str(encoded).encode() if isinstance(encoded, int) else encoded
    assert identical(codec.decode(stored), value)


@fuzz
@given(data=st.data())
def test_a_damaged_payload_raises_only_package_errors(codec: Any, serializer: str, data: st.DataObject):
    encoded = codec.encode(data.draw(VALUES[serializer]))
    payload = bytearray(encoded if isinstance(encoded, bytes) else str(encoded).encode())
    if payload:
        position = data.draw(st.integers(0, len(payload) - 1))
        if data.draw(st.booleans()):
            del payload[position:]
        else:
            payload[position] ^= data.draw(st.integers(1, 255))
    with suppress(SerializerError, CompressorError):
        codec.decode(bytes(payload))
