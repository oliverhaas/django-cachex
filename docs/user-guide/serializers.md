# Serializers

The `serializer` option sets how the cache encodes values before it sends them to Valkey or Redis:

```python
CACHES = {
    "default": {
        "BACKEND": "django_cachex.cache.ValkeyCache",
        "LOCATION": "valkey://127.0.0.1:6379/1",
        "OPTIONS": {
            "serializer": "django_cachex.serializers.json.JsonSerializer",
        },
    }
}
```

## Available Serializers

| Serializer | Description | Extra |
|------------|-------------|-------|
| `django_cachex.serializers.pickle.PickleSerializer` | Python pickle (default), for nearly all Python types | (stdlib) |
| `django_cachex.serializers.json.JsonSerializer` | JSON via Django's `DjangoJSONEncoder` | (stdlib) |
| `django_cachex.serializers.msgpack.MsgpackSerializer` | MessagePack via `msgpack` | `msgpack` |
| `django_cachex.serializers.orjson.OrjsonSerializer` | Rust-backed JSON | `orjson` |
| `django_cachex.serializers.ormsgpack.OrmsgpackSerializer` | Rust-backed MessagePack | `ormsgpack` |

!!! warning "Pickle runs code on load"
    Loading a pickle can run any code it names. Anyone who can write to the
    cache server can therefore run code in every process that reads from it.
    Restrict write access to the server, or use a JSON or MessagePack
    serializer.

Install an optional serializer with its extra:

```console
uv add django-cachex[msgpack]
uv add django-cachex[orjson]
uv add django-cachex[ormsgpack]
```

!!! warning "orjson has unfixed security bugs"
    As of December 2026, orjson 2.0.10 to 3.13.0, the newest release, have known
    vulnerabilities, and no release fixes them. Encoding some nested or mixed
    lists can write past a buffer, which can crash the process or run an
    attacker's code
    ([GHSA-x24x-6cph-g679](https://github.com/advisories/GHSA-x24x-6cph-g679),
    [GHSA-gxwc-9pfr-x84p](https://github.com/advisories/GHSA-gxwc-9pfr-x84p)).
    Decoding crafted JSON can give a value to the wrong key
    ([GHSA-8w9h-qcf8-jg86](https://github.com/advisories/GHSA-8w9h-qcf8-jg86)).
    Do not use `OrjsonSerializer` for data that users can influence.
    `JsonSerializer` does not use orjson and reads the values that orjson
    wrote, so you can switch to it without clearing the cache.

orjson publishes no wheels for the free-threaded build (cp314t), so use another
serializer on 3.14t.

## Constructor options

`serializer` takes a dotted path, a class or an instance. The cache instantiates a dotted path or class with no arguments, so pass an instance to set an option. Two serializers take a keyword-only option:

| Serializer | Option | Default |
|------------|--------|---------|
| `PickleSerializer` | `protocol` | `pickle.DEFAULT_PROTOCOL` |
| `JsonSerializer` | `encoder_class` | `DjangoJSONEncoder` |

```python
from django_cachex.serializers.pickle import PickleSerializer

"OPTIONS": {
    "serializer": PickleSerializer(protocol=5),
}
```

## Type compatibility

A check mark means the value comes back as the same type. `~ type` means it
comes back as that type, and the caller converts it on read. A cross means
`dumps` raises `SerializerError`.

| Type | pickle | json (Django) | msgpack | orjson | ormsgpack |
|------|:------:|:-------------:|:-------:|:------:|:---------:|
| JSON primitives (`str`, `int`, `float`, `bool`, `None`, `list`, `dict`) | ✓ | ✓ | ✓ | ✓ | ✓ |
| `bytes` | ✓ | ✗ | ✓ | ✗ | ✓ |
| `tuple` | ✓ | ~ list | ~ list | ~ list | ~ list |
| `set` / `frozenset` | ✓ | ✗ | ✗ | ✗ | ✗ |
| `datetime` / `date` / `time` | ✓ | ~ str | ✗ | ~ str | ~ str |
| `timedelta` | ✓ | ~ str | ✗ | ✗ | ✗ |
| `Decimal` | ✓ | ~ str | ✗ | ✗ | ✗ |
| `UUID` | ✓ | ~ str | ✗ | ~ str | ~ str |
| `complex` | ✓ | ✗ | ✗ | ✗ | ✗ |
| `dataclass` instance | ✓ | ✗ | ✗ | ~ dict | ~ dict |
| `Enum` | ✓ | ✗ | ✗ | ~ value | ~ value |

Two primitives have limits. orjson stores a `float` NaN or infinity as `null`, so it comes back as `None`. An `int` below `-2**63` or above `2**64 - 1` makes `dumps` raise `SerializerError` on msgpack, orjson and ormsgpack.

For Django model instances and types the table does not list, use `pickle` or
a custom serializer. For JSON-compatible values, `orjson` and `ormsgpack` are
the fastest encoders on batch writes, and `json` is the slowest. Read the
warning above before you pick `orjson`. The encoder changes single-key
operations little. See the
[serializer benchmark](../reference/benchmarks.md#serializers).

## Fallback for Migration

To migrate between formats, pass a list of serializers. The cache writes with
the first and tries each in order on read. The list can mix instances and
dotted paths:

```python
"OPTIONS": {
    "serializer": [
        "django_cachex.serializers.json.JsonSerializer",     # Write with new format
        "django_cachex.serializers.pickle.PickleSerializer", # Read old format
    ],
}
```

## Custom Serializers

Subclass `BaseSerializer` and implement `_dumps` and `_loads`. The base class
wraps their exceptions in `SerializerError`, so a failed read falls through to
the next serializer in the fallback list:

```python
from django_cachex.serializers.base import BaseSerializer


class MySerializer(BaseSerializer):
    def _dumps(self, obj):
        return my_encode(obj)  # must return bytes

    def _loads(self, data):
        return my_decode(data)
```
