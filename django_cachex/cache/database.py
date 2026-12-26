"""Cachex DatabaseCache: drop-in replacement for Django's DatabaseCache.

Extends ``django.core.cache.backends.db.DatabaseCache`` with the cachex
extension surface (lists, sets, hashes, sorted sets, TTL ops, key scanning,
admin info) implemented natively against the underlying cache table.

Notable design points:

- Compound ops run inside a single ``transaction.atomic()`` block with a
  ``SELECT ... FOR UPDATE`` row lock (PostgreSQL, MySQL/InnoDB). Two
  concurrent ``lpush``/``sadd``/``hincrby`` calls against the same key are
  serialized at the database, eliminating the GET-then-SET race the naive
  emulation path is exposed to. SQLite has no row locks. Under Django's
  default deferred transactions, concurrent writers can fail with
  ``OperationalError`` ("database is locked"), some without waiting,
  though none loses an update. With ``"transaction_mode": "IMMEDIATE"``
  in the database's ``OPTIONS``, each takes the write lock when it begins
  and waits for it, up to the ``timeout`` option. On MySQL, run the
  connection at ``READ COMMITTED`` (Django's own recommendation). Under the
  InnoDB default of ``REPEATABLE READ``, the ``FOR UPDATE`` on a row that
  does not exist yet takes a gap lock, so two clients creating the same key
  at the same time deadlock and one gets an ``OperationalError`` instead of
  the insert retry.
- One pickle round-trip per op, the same shape Django's stock backend
  uses (``pickle.dumps``, then base64, into a ``TEXT`` column). No double
  encoding through the public ``set``/``get`` surface.
- Existing keys preserve their ``expires`` column on in-place mutation;
  only new rows get a fresh ``expires`` (set to ``datetime.max``,
  matching Django's "no expiry" sentinel for compound ops).
- Reads go through ``router.db_for_read`` while compound ops write through
  ``router.db_for_write``. Under a primary/replica router the two resolve
  to different connections, so a read op (``llen``, ``hgetall``, ``type``,
  ``keys``, ``ttl``, ``info``) issued right after a write can observe a
  stale replica. The atomicity guarantee above covers concurrent writers
  against one row, not read-after-write visibility across replicas; route
  this cache's model to a single database if you need that.

Usage::

    CACHES = {
        "default": {
            "BACKEND": "django_cachex.cache.DatabaseCache",
            "LOCATION": "django_cache_table",
        },
    }

Then run ``manage.py createcachetable``.
"""

import base64
import logging
import pickle
import random
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, cast

from asgiref.sync import sync_to_async
from django.conf import settings
from django.core.cache.backends.base import DEFAULT_TIMEOUT
from django.core.cache.backends.db import DatabaseCache as DjangoDatabaseCache
from django.db import DatabaseError, IntegrityError, connections, models, router, transaction

from django_cachex.cache.base import (
    _NOT_AN_INTEGER,
    _USE_RESP,
    BaseCachex,
    CachexSupportLevel,
    _float_sum,
    _int64_sum,
    _is_int64,
    _scan_page,
)
from django_cachex.exceptions import NotSupportedError, WrongTypeError
from django_cachex.types import KeyType
from django_cachex.utils import (
    _apply_zrange_limit,
    _as_incremented_score,
    _as_score,
    _glob_to_like,
    _glob_to_regex,
    _lpos_positions,
    _score_bound,
    _validate_hset_items,
    _validate_linsert_where,
    _validate_lpos_args,
    _validate_pop_count,
    _validate_set_flags,
    _validate_zadd_flags,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence

    from django.db.backends.base.base import BaseDatabaseWrapper

logger = logging.getLogger(__name__)

# Sentinels for compound-op transforms.
_MISSING = object()  # current value: row absent (or expired)
_DELETE = object()  # transform output: drop the row

# How often a compound op redoes its read-modify-write after losing an insert race.
_INSERT_RACE_ATTEMPTS = 3

# Alias for the ``set`` builtin shadowed by the ``set`` method (PEP 649 defers
# annotations at runtime, but type checkers still resolve them in class scope).
_set = set


class _List(list[Any]):
    """Tagged ``list`` marking a key as a RESP list.

    Compound structures are persisted as pickled Python containers, so
    structure alone cannot tell a RESP list from a plain ``list`` stored via
    ``cache.set()``, nor a hash from a sorted set. Only values produced by
    the matching ops carry the tag (pickle preserves the subclass); anything
    else is opaque and reports as ``STRING``. Mirrors ``LocMemCache``'s
    tagged collections.
    """


class _Set(_set[Any]):
    """Tagged ``set`` marking a key as a RESP set. See :class:`_List`."""


class _Hash(dict[str, Any]):
    """Tagged ``dict`` marking a key as a RESP hash. See :class:`_List`."""


class _ZSet(dict[Any, float]):
    """Tagged ``dict`` marking a key as a RESP sorted set. See :class:`_List`."""


# Redis has no empty collections, so emptying one of these drops the key
# instead of persisting it.
_TAGGED_COLLECTIONS = (_List, _Set, _Hash, _ZSet)


_TYPE_TAGS: dict[KeyType, type] = {
    KeyType.LIST: _List,
    KeyType.SET: _Set,
    KeyType.HASH: _Hash,
    KeyType.ZSET: _ZSet,
}


def _now() -> datetime:
    """Current time, microseconds truncated to match Django's stored precision."""
    tz = UTC if settings.USE_TZ else None
    return datetime.now(tz=tz).replace(microsecond=0)


def _no_expiry_dt() -> datetime:
    """The naive ``datetime.max`` Django writes for ``timeout=None``.

    Naive under ``USE_TZ`` too, mirroring ``_base_set``: attaching UTC here
    would make ``adapt_datetimefield_value`` convert to the database
    ``TIME_ZONE``, and any zone east of UTC pushes the year past 9999.
    """
    return datetime.max.replace(microsecond=0)  # noqa: DTZ901


def _adapt_dt(conn: BaseDatabaseWrapper, dt: datetime) -> Any:
    """Adapt a datetime for the given database connection."""
    return conn.ops.adapt_datetimefield_value(dt.replace(microsecond=0))


def _normalize_expires(raw: Any, conn: BaseDatabaseWrapper) -> datetime | None:
    """Convert a raw ``expires`` cell to a tz-aligned ``datetime`` (or None)."""
    if raw is None:
        return None
    if isinstance(raw, datetime):
        dt = raw
    else:
        # SQLite reads expires back as a string. Use Django's converters
        # to re-parse it the same way the ORM would.
        expression = models.Expression(output_field=models.DateTimeField())
        converters = conn.ops.get_db_converters(expression) + expression.get_db_converters(conn)
        dt = raw
        for converter in converters:
            dt = converter(dt, expression, conn)
        if not isinstance(dt, datetime):
            return None
    if settings.USE_TZ and dt.tzinfo is None:
        # The column holds a wall clock in the database ``TIME_ZONE``, which is
        # what ``adapt_datetimefield_value`` wrote; ``conn.timezone`` defaults to UTC.
        dt = dt.replace(tzinfo=conn.timezone or UTC)
    elif not settings.USE_TZ and dt.tzinfo is not None:
        dt = dt.replace(tzinfo=None)
    return dt


class DatabaseCache(BaseCachex, DjangoDatabaseCache):
    """DatabaseCache with native cachex extensions.

    Drop-in replacement for ``django.core.cache.backends.db.DatabaseCache``.
    Standard cache ops (``get``/``set``/``delete``/...) are inherited
    unchanged. Cachex extensions read and write the cache table directly
    inside ``transaction.atomic()`` blocks with row-level locking, so
    compound ops are serialized correctly even under concurrent writers.
    SQLite has no row locks; the module docstring covers what happens there.

    Data structures (lists, sets, hashes, sorted sets) are stored as
    pickled-then-base64 Python objects in the existing ``value`` column;
    no schema changes needed beyond ``createcachetable``.
    """

    _cachex_support: CachexSupportLevel = "cachex"

    # =========================================================================
    # Connection / table plumbing
    # =========================================================================

    def _get_table_name(self) -> str:
        """Get the database table name for this cache."""
        return cast("Any", self)._table

    def _get_connection(self, *, write: bool = False) -> BaseDatabaseWrapper:
        """Return the router-aware database connection for this cache."""
        if write:
            db = router.db_for_write(self.cache_model_class)
        else:
            db = router.db_for_read(self.cache_model_class)
        return connections[db]

    def _decode_value(self, raw: Any, conn: BaseDatabaseWrapper) -> Any:
        """Decode a stored ``value`` column back to its Python value."""
        stored = conn.ops.process_clob(raw)
        return pickle.loads(base64.b64decode(stored.encode()))  # noqa: S301

    def _encode_value(self, value: Any) -> str:
        """Encode a Python value for storage in the ``value`` column."""
        pickled = pickle.dumps(value, self.pickle_protocol)
        return base64.b64encode(pickled).decode("latin1")

    def _internal_key(self, key: str, version: int | None = None) -> str:
        """Resolve a user key (with version) to the internal cache-table key."""
        return self.make_key(str(key), version=version)

    # =========================================================================
    # Core read / atomic compound op
    # =========================================================================

    def _read(self, internal_key: str) -> Any:
        """Read a key's value, returning ``_MISSING`` if missing or expired."""
        conn = self._get_connection()
        quote = conn.ops.quote_name
        table = quote(self._get_table_name())
        with conn.cursor() as cursor:
            cursor.execute(
                f"SELECT {quote('value')}, {quote('expires')} FROM {table} "  # noqa: S608
                f"WHERE {quote('cache_key')} = %s",
                [internal_key],
            )
            row = cursor.fetchone()
        if row is None:
            return _MISSING
        raw_value, raw_expires = row
        expires_dt = _normalize_expires(raw_expires, conn)
        if expires_dt is None or expires_dt <= _now():
            return _MISSING
        return self._decode_value(raw_value, conn)

    def _locked_read(
        self,
        cursor: Any,
        conn: BaseDatabaseWrapper,
        select_sql: str,
        delete_sql: str,
        internal_key: str,
    ) -> tuple[Any, bool]:
        """Read a key through an already-open cursor, returning ``(value, row_exists)``.

        ``select_sql`` is expected to carry ``FOR UPDATE`` where the backend
        supports it, so the row stays locked for the caller's transaction.
        Expired rows are deleted and reported as missing.
        """
        cursor.execute(select_sql, [internal_key])
        row = cursor.fetchone()
        if row is None:
            return _MISSING, False
        raw_value, raw_expires = row
        expires_dt = _normalize_expires(raw_expires, conn)
        if expires_dt is None or expires_dt <= _now():
            cursor.execute(delete_sql, [internal_key])
            return _MISSING, False
        return self._decode_value(raw_value, conn), True

    def _atomic_compound(  # noqa: C901
        self,
        internal_key: str,
        transform: Callable[[Any], tuple[Any, Any]],
    ) -> Any:
        """Atomically read-modify-write a single key.

        ``transform(current_value)`` receives the deserialized stored value
        (or ``_MISSING`` for absent/expired rows) and returns a
        ``(new_value, return_value)`` tuple. If ``new_value`` is ``_DELETE``
        (or an empty tagged collection, which Redis cannot represent), the
        row is deleted; if it is ``_MISSING``, nothing is written;
        otherwise it is upserted. The existing ``expires`` is preserved on
        UPDATE; new rows get ``datetime.max`` (no expiry, matches Redis
        compound-op semantics). An insert that finds the table over
        ``MAX_ENTRIES`` rolls its transaction back, culls outside it as
        Django's ``_base_set`` does, and runs again.

        Losing the insert race against a concurrent writer re-runs the whole
        read-modify-write against the row they committed, so their value is
        merged rather than clobbered.

        Called inside a caller's ``transaction.atomic()`` block (for example
        under ``ATOMIC_REQUESTS``), the ``atomic`` below is only a savepoint,
        and SQL row locks are released by the outermost commit or rollback,
        not by releasing a savepoint. The ``FOR UPDATE`` lock on the key's
        row is therefore held until the caller's transaction ends, and a
        second compound op on the same key from another connection blocks
        for that long. Keep compound ops out of long-running transactions.
        """
        # Resolve once: a load-balancing router asked twice could give the
        # cursor and the atomic block different connections, unlocking the row.
        db = router.db_for_write(self.cache_model_class)
        conn = connections[db]
        quote = conn.ops.quote_name
        table = quote(self._get_table_name())
        select_sql = (
            f"SELECT {quote('value')}, {quote('expires')} FROM {table} "  # noqa: S608
            f"WHERE {quote('cache_key')} = %s"
        )
        if conn.features.has_select_for_update:
            select_sql += " FOR UPDATE"
        delete_sql = f"DELETE FROM {table} WHERE {quote('cache_key')} = %s"  # noqa: S608
        update_sql = f"UPDATE {table} SET {quote('value')} = %s WHERE {quote('cache_key')} = %s"  # noqa: S608
        insert_sql = (
            f"INSERT INTO {table} ({quote('cache_key')}, {quote('value')}, {quote('expires')}) "  # noqa: S608
            f"VALUES (%s, %s, %s)"
        )
        attempt = 0
        culled = False
        while True:
            with transaction.atomic(using=db), conn.cursor() as cursor:
                current, row_exists = self._locked_read(cursor, conn, select_sql, delete_sql, internal_key)
                new_value, ret = transform(current)
                if isinstance(new_value, _TAGGED_COLLECTIONS) and not new_value:
                    new_value = _DELETE
                if new_value is _DELETE:
                    if row_exists:
                        cursor.execute(delete_sql, [internal_key])
                    return ret
                if new_value is _MISSING:
                    return ret
                encoded = self._encode_value(new_value)
                if row_exists:
                    cursor.execute(update_sql, [encoded, internal_key])
                    return ret
                if not culled:
                    cursor.execute(f"SELECT COUNT(*) FROM {table}")  # noqa: S608
                    num = cursor.fetchone()[0]
                if culled or num <= self._max_entries:
                    try:
                        # Savepoint so a lost insert race doesn't poison the outer
                        # transaction on backends that abort on IntegrityError.
                        with transaction.atomic(using=db):
                            cursor.execute(insert_sql, [internal_key, encoded, _adapt_dt(conn, _no_expiry_dt())])
                    except IntegrityError:
                        # A concurrent writer created the row between our SELECT and
                        # INSERT; redo the read-modify-write against their value.
                        # The last attempt re-raises, so the loop always exits
                        # through a return or an exception.
                        attempt += 1
                        if attempt >= _INSERT_RACE_ATTEMPTS:
                            raise
                        continue
                    return ret
                # Cull outside the row lock, as _base_set does, since a concurrent cull can
                # deadlock with it. PostgreSQL also releases the lock when a savepoint rolls back.
                transaction.set_rollback(True, using=db)
            with conn.cursor() as cursor:
                cast("Any", self)._cull(db, cursor, _now(), num)
            culled = True

    # =========================================================================
    # Standard set / aset
    #
    # ``nx`` maps to Django's existing ``_base_set("add", ...)`` (INSERT-or-fail
    # inside ``transaction.atomic``); ``xx`` / ``get`` aren't implementable on
    # the cache table without extra round trips and aren't currently
    # supported.
    # =========================================================================

    def set(
        self,
        key: str,
        value: Any,
        timeout: float | None = DEFAULT_TIMEOUT,
        version: int | None = None,
        *,
        nx: bool = False,
        xx: bool = False,
        get: bool = False,
    ) -> Any:
        """Set a value, optionally with ``nx=True`` for set-if-not-exists.

        ``xx`` and ``get`` raise :class:`NotSupportedError` on this backend.
        With ``nx=True``, returns ``True`` if the row was inserted, ``False``
        if a row already existed.
        """
        _validate_set_flags(nx=nx, xx=xx)
        if xx or get:
            raise NotSupportedError("set with xx/get", self.__class__.__name__, detail=_USE_RESP)
        if nx:
            internal_key = self.make_and_validate_key(key, version=version)
            # ``_base_set`` is Django's internal hook (private in stubs); accessed
            # via ``cast`` because the django-stubs surface omits it.
            return cast("Any", self)._base_set("add", internal_key, value, timeout)
        return super().set(key, value, timeout, version)

    async def aset(
        self,
        key: str,
        value: Any,
        timeout: float | None = DEFAULT_TIMEOUT,
        version: int | None = None,
        *,
        nx: bool = False,
        xx: bool = False,
        get: bool = False,
    ) -> Any:
        """Async: see :meth:`set`."""
        _validate_set_flags(nx=nx, xx=xx)
        if xx or get:
            raise NotSupportedError("aset with xx/get", self.__class__.__name__, detail=_USE_RESP)
        if nx:
            return await sync_to_async(self.set, thread_sensitive=True)(
                key,
                value,
                timeout,
                version,
                nx=True,
            )
        return await super().aset(key, value, timeout, version)

    def _base_set(self, mode: str, key: str, value: Any, timeout: float | None = DEFAULT_TIMEOUT) -> bool:
        stored = cast("Any", super())._base_set(mode, key, value, timeout)
        # Reads miss a row from its expiry on, but Django's add() overwrites it only from the next second.
        if stored or mode != "add" or not self._delete_expired(key):
            return stored
        return cast("Any", super())._base_set(mode, key, value, timeout)

    def _delete_expired(self, internal_key: str) -> bool:
        """Delete the row of a key that has expired; return whether there was one."""
        conn = self._get_connection(write=True)
        quote = conn.ops.quote_name
        try:
            with transaction.atomic(using=conn.alias), conn.cursor() as cursor:
                cursor.execute(
                    f"DELETE FROM {quote(self._get_table_name())} "  # noqa: S608
                    f"WHERE {quote('cache_key')} = %s AND {quote('expires')} <= %s",
                    [internal_key, _adapt_dt(conn, _now())],
                )
                return bool(cursor.rowcount > 0)
        except DatabaseError:
            # As Django's add(), which reports False then.
            return False

    # String operations (RESP-faithful overrides)

    def get(self, key: str, default: Any = None, version: int | None = None) -> Any:
        """Get a value, mirroring Redis ``GET``: WRONGTYPE on non-string keys.

        A key holding a RESP collection (list/set/hash/zset, written via the
        respective ops) cannot be retrieved through the string ``GET`` API.
        Redis raises ``WRONGTYPE`` and so do we, rather than handing back the
        private tagged container.
        """
        found = super().get_many([key], version)
        if key not in found:
            return default
        value = found[key]
        if isinstance(value, _TAGGED_COLLECTIONS):
            msg = f"WRONGTYPE Key {key!r} does not hold a string value."
            raise WrongTypeError(msg)
        return value

    def get_many(self, keys: Iterable[str], version: int | None = None) -> dict[str, Any]:
        """Get many values at once, mirroring Redis ``MGET``.

        ``MGET`` reports a list/set/hash/zset key as nil rather than failing
        the batch, so keys holding a RESP collection are omitted from the
        result, the same way ``LocMemCache`` and ``RespCache`` omit them.
        """
        found = super().get_many(keys, version)
        return {k: v for k, v in found.items() if not isinstance(v, _TAGGED_COLLECTIONS)}

    def delete(self, key: str, version: int | None = None) -> bool:
        """Delete a key. Returns ``True`` only for a live key, like Redis ``DEL``."""
        return self.delete_many([key], version=version) > 0

    def delete_many(self, keys: Iterable[str], version: int | None = None) -> int:  # ty: ignore[incompatible-method-override]
        """Delete keys and return how many were live, like Redis ``DEL``.

        Django's version counts expired rows too and returns ``None``. Expired
        rows are still removed, in a second statement when a key was not live.
        """
        internal_keys = [self.make_and_validate_key(key, version=version) for key in keys]
        if not internal_keys:
            return 0
        conn = self._get_connection(write=True)
        quote = conn.ops.quote_name
        table = quote(self._get_table_name())
        where = f"{quote('cache_key')} IN ({', '.join(['%s'] * len(internal_keys))}) AND {quote('expires')}"
        params = [*internal_keys, _adapt_dt(conn, _now())]
        with conn.cursor() as cursor:
            cursor.execute(f"DELETE FROM {table} WHERE {where} > %s", params)  # noqa: S608
            deleted = cursor.rowcount
            if deleted < len(internal_keys):
                cursor.execute(f"DELETE FROM {table} WHERE {where} <= %s", params)  # noqa: S608
        return deleted

    def clear(self) -> bool:  # ty: ignore[incompatible-method-override]
        """Delete every row in the cache table. Returns ``True``, as ``RespCache.clear`` does."""
        super().clear()
        return True

    def incr(self, key: str, delta: int = 1, version: int | None = None) -> int:
        """Increment a value, mirroring Redis ``INCRBY`` on an existing key.

        ``BaseCache.incr`` is an unlocked ``get`` then ``set``, so two
        concurrent increments can lose one and the ``set`` resets the TTL to
        the default. Running the read-modify-write through
        :meth:`_atomic_compound` serializes it on the row lock and keeps
        ``expires``. A missing key still raises ``ValueError`` per the Django
        contract; ``aincr``/``decr``/``adecr`` dispatch here on both Django 6.0
        and 6.1 (6.0 would otherwise compose ``aincr`` from ``aget``/``aset``).
        A value or delta that is not a 64-bit integer raises ``ValueError``,
        as does a sum past that range.
        """
        if not _is_int64(delta):
            raise ValueError(_NOT_AN_INTEGER)
        internal_key = self.make_and_validate_key(key, version=version)

        def transform(current: Any) -> tuple[Any, int]:
            if current is _MISSING:
                msg = f"Key '{key}' not found"
                raise ValueError(msg)
            if isinstance(current, _TAGGED_COLLECTIONS):
                msg = f"WRONGTYPE Key {key!r} does not hold a string value."
                raise WrongTypeError(msg)
            if not _is_int64(current):
                raise ValueError(_NOT_AN_INTEGER)
            new_value = _int64_sum(current, delta)
            return new_value, new_value

        return cast("int", self._atomic_compound(internal_key, transform))

    def incr_version(self, key: str, delta: int = 1, version: int | None = None) -> int:
        """Move a key to a new version, mirroring Redis ``RENAME``.

        ``BaseCache.incr_version`` is a ``get``/``set``/``delete`` round trip,
        so it would raise :class:`~django_cachex.exceptions.WrongTypeError` on
        a collection key and reset the TTL on a string one. Renaming the row
        moves any type and keeps ``expires``, matching ``LocMemCache`` and
        ``RespCache``. ``delta=0`` only checks that the key is live, like
        ``RENAME key key``. ``aincr_version`` dispatches here.
        """
        if version is None:
            version = self.version
        old_key = self.make_and_validate_key(key, version=version)
        new_key = self.make_and_validate_key(key, version=version + delta)
        db = router.db_for_write(self.cache_model_class)
        conn = connections[db]
        quote = conn.ops.quote_name
        table = quote(self._get_table_name())
        with transaction.atomic(using=db), conn.cursor() as cursor:
            if new_key != old_key:
                cursor.execute(
                    f"DELETE FROM {table} WHERE {quote('cache_key')} = %s",  # noqa: S608
                    [new_key],
                )
            cursor.execute(
                f"UPDATE {table} SET {quote('cache_key')} = %s "  # noqa: S608
                f"WHERE {quote('cache_key')} = %s AND {quote('expires')} > %s",
                [new_key, old_key, _adapt_dt(conn, _now())],
            )
            if cursor.rowcount <= 0:
                # Raising inside the block rolls the destination delete back.
                msg = f"Key '{key}' not found"
                raise ValueError(msg)
        return version + delta

    # =========================================================================
    # TTL Operations
    # =========================================================================

    def ttl(self, key: str, version: int | None = None) -> int | None:
        """Return seconds remaining; ``-2`` if missing/expired, ``None`` if no expiry."""
        conn = self._get_connection()
        quote = conn.ops.quote_name
        table = quote(self._get_table_name())
        internal_key = self._internal_key(key, version=version)
        with conn.cursor() as cursor:
            cursor.execute(
                f"SELECT {quote('expires')} FROM {table} WHERE {quote('cache_key')} = %s",  # noqa: S608
                [internal_key],
            )
            row = cursor.fetchone()
        if row is None:
            return -2
        expires_dt = _normalize_expires(row[0], conn)
        if expires_dt is None:
            return -2
        now = _now()
        if expires_dt <= now:
            return -2
        # Django stores "no expiry" as datetime.max; the RESP backends
        # report a key without a TTL as None, so surface that.
        if expires_dt.year >= datetime.max.year:  # noqa: DTZ901
            return None
        return int((expires_dt - now).total_seconds())

    def touch(self, key: str, timeout: float | None = DEFAULT_TIMEOUT, version: int | None = None) -> bool:
        """Set a new timeout on a live key. Returns ``False`` for a missing or expired key.

        Django's ``touch`` updates an expired row too, which revived its stale value.
        """
        backend_timeout = self.get_backend_timeout(timeout)
        if backend_timeout is None:
            new_expires = _no_expiry_dt()
        else:
            new_expires = datetime.fromtimestamp(backend_timeout, tz=UTC if settings.USE_TZ else None)
        conn = self._get_connection(write=True)
        quote = conn.ops.quote_name
        table = quote(self._get_table_name())
        internal_key = self.make_and_validate_key(key, version=version)
        with conn.cursor() as cursor:
            cursor.execute(
                f"UPDATE {table} SET {quote('expires')} = %s "  # noqa: S608
                f"WHERE {quote('cache_key')} = %s AND {quote('expires')} > %s",
                [_adapt_dt(conn, new_expires), internal_key, _adapt_dt(conn, _now())],
            )
            return cursor.rowcount > 0

    def expire(self, key: str, timeout: int | timedelta, version: int | None = None) -> bool:
        """Set the TTL of a key. Returns ``True`` if the key existed and was live."""
        if isinstance(timeout, timedelta):
            timeout_secs = timeout.total_seconds()
        else:
            timeout_secs = float(timeout)
        now = _now()
        new_expires = now + timedelta(seconds=timeout_secs)
        conn = self._get_connection(write=True)
        quote = conn.ops.quote_name
        table = quote(self._get_table_name())
        internal_key = self._internal_key(key, version=version)
        with conn.cursor() as cursor:
            cursor.execute(
                f"UPDATE {table} SET {quote('expires')} = %s "  # noqa: S608
                f"WHERE {quote('cache_key')} = %s AND {quote('expires')} > %s",
                [_adapt_dt(conn, new_expires), internal_key, _adapt_dt(conn, now)],
            )
            return cursor.rowcount > 0

    def persist(self, key: str, version: int | None = None) -> bool:
        """Remove the TTL by setting expires to ``datetime.max``.

        Returns False, like Redis ``PERSIST``, for a missing or expired key
        (an expired row stays expired) and for a key that has no TTL.
        """
        now = _now()
        conn = self._get_connection(write=True)
        quote = conn.ops.quote_name
        table = quote(self._get_table_name())
        internal_key = self._internal_key(key, version=version)
        no_expiry = _adapt_dt(conn, _no_expiry_dt())
        with conn.cursor() as cursor:
            cursor.execute(
                f"UPDATE {table} SET {quote('expires')} = %s "  # noqa: S608
                f"WHERE {quote('cache_key')} = %s AND {quote('expires')} > %s AND {quote('expires')} < %s",
                [no_expiry, internal_key, _adapt_dt(conn, now), no_expiry],
            )
            return cursor.rowcount > 0

    # =========================================================================
    # Type Detection
    # =========================================================================

    def type(self, key: str, version: int | None = None) -> KeyType | None:
        """Get the RESP data type of a key.

        Mirrors Redis ``TYPE``: only values created by RESP ops (lpush, sadd,
        hset, zadd, ...) report as ``LIST``/``SET``/``HASH``/``ZSET``. Anything
        stored via plain ``cache.set()`` is opaque and reports as ``STRING``,
        regardless of the underlying Python type.
        """
        value = self._read(self._internal_key(key, version=version))
        return None if value is _MISSING else self._type_of(value)

    @staticmethod
    def _type_of(value: Any) -> KeyType:
        if isinstance(value, _ZSet):
            return KeyType.ZSET
        if isinstance(value, _Hash):
            return KeyType.HASH
        if isinstance(value, _List):
            return KeyType.LIST
        if isinstance(value, _Set):
            return KeyType.SET
        return KeyType.STRING

    # =========================================================================
    # Key Operations
    # =========================================================================

    def keys(self, pattern: str = "*", version: int | None = None) -> list[str]:
        """List user keys matching ``pattern`` (Redis-style glob).

        Globs translate to SQL ``LIKE`` wildcards where there is an
        equivalent (``*`` to ``%``, ``?`` to ``_``); a ``[...]`` class widens
        to ``_`` and the rows it over-matches are dropped in Python. Rows are
        stripped back to user keys by the exact prefix ``make_key`` produces
        for ``version`` (default: this cache's ``self.version``), so a custom
        ``KEY_FUNCTION`` that appends the user key works too.
        """
        return self._matching_keys(pattern, version=version)

    def scan(
        self,
        cursor: int = 0,
        pattern: str = "*",
        count: int | None = None,
        version: int | None = None,
        key_type: str | None = None,
    ) -> tuple[int, list[str]]:
        """Perform a single SCAN iteration in the ``BaseCachex.scan`` hash order.

        ``key_type`` is resolved in the query that lists the keys, so a typed
        scan costs one round trip; the ``BaseCachex.scan`` default calls
        :meth:`type` once per matching key instead.
        """
        keys = self._matching_keys(pattern, version=version, key_type=key_type)
        return _scan_page(keys, cursor, 100 if count is None else count)

    def _matching_keys(self, pattern: str, version: int | None, key_type: str | None = None) -> list[str]:
        """Return the user keys matching ``pattern``, optionally of one type.

        A type filter goes into the query: pickle writes the tagged
        collection's class name into the stored bytes, so a ``LIKE`` over the
        base64 ``value`` column narrows the rows to the candidates and only
        those are decoded to confirm the type.
        """
        wanted: KeyType | None = None
        if key_type is not None:
            try:
                wanted = KeyType(key_type)
            except ValueError:
                return []
            if wanted not in _TYPE_TAGS and wanted is not KeyType.STRING:
                # A cache table row is a string or one of the tagged
                # collections; nothing else can match.
                return []
        conn = self._get_connection()
        quote = conn.ops.quote_name
        table = quote(self._get_table_name())
        prep = conn.ops.prep_for_like_query
        # Anchor to ``KEY_PREFIX:VERSION:`` so ``pattern="*"`` can't leak
        # other versions or prefixes.
        prefixed = self.make_key(pattern, version=version)
        key_prefix = self.make_key("", version=version)
        # Translate glob wildcards over the user-supplied tail only: a ``*`` in
        # KEY_PREFIX or the version segment is data, so it stays escaped.
        if prefixed.startswith(key_prefix):
            sql_pattern = prep(key_prefix) + _glob_to_like(prefixed[len(key_prefix) :], prep)
        else:
            sql_pattern = _glob_to_like(prefixed, prep)
        # ``operators`` is set per vendor on the concrete wrapper; the
        # django-stubs surface omits it, hence the ``cast``.
        like_clause = cast("Any", conn).operators["contains"]
        columns = quote("cache_key") if wanted is None else f"{quote('cache_key')}, {quote('value')}"
        where = [f"{quote('cache_key')} {like_clause}", f"{quote('expires')} > %s"]
        params: list[Any] = [sql_pattern, _adapt_dt(conn, _now())]
        if wanted in _TYPE_TAGS:
            # Pickle writes the tagged class's module and name into the stream
            # verbatim, so a row holding one always carries that byte run.
            tag = _TYPE_TAGS[wanted]
            name = tag.__name__.encode()
            blob = pickle.dumps(tag(), self.pickle_protocol)
            start = blob.index(tag.__module__.encode())
            marker = blob[start : blob.index(name, start) + len(name)]
            # Base64 packs three bytes per four characters, so the run lands at
            # one of three alignments; the end groups mix in neighbouring bytes.
            fragments = [
                base64.b64encode(bytes(phase) + marker).decode("ascii")[4 if phase else 0 : -4] for phase in range(3)
            ]
            where.append("(" + " OR ".join(f"{quote('value')} {like_clause}" for _ in fragments) + ")")
            params.extend(f"%{prep(fragment)}%" for fragment in fragments)
        with conn.cursor() as cursor:
            cursor.execute(
                f"SELECT {columns} FROM {table} "  # noqa: S608
                f"WHERE {' AND '.join(where)} ORDER BY {quote('cache_key')}",
                params,
            )
            rows = cursor.fetchall()
        # ``LIKE`` only narrows the row set: it has no character classes and
        # SQLite folds ASCII case, so every row is re-checked against the glob.
        matches = _glob_to_regex(pattern).match
        result = []
        for cache_key, *rest in rows:
            if wanted is not None and self._type_of(self._decode_value(rest[0], conn)) is not wanted:
                continue
            if cache_key.startswith(key_prefix):
                # Whatever ``KEY_FUNCTION`` put in front of the user key, this
                # is it (``LocMemCache`` strips the same way), so ``make_key``
                # of the result is the row again and ``delete_pattern`` hits.
                user_key = cache_key[len(key_prefix) :]
            else:
                # A key function that does not end with the user key; assume
                # Django's ``prefix:version:key`` layout.
                parts = cache_key.split(":", 2)
                user_key = parts[2] if len(parts) >= 3 else cache_key
            if matches(user_key):
                result.append(user_key)
        return result

    def iter_keys(
        self,
        pattern: str = "*",
        version: int | None = None,
        itersize: int | None = None,
    ) -> Iterator[str]:
        """Iterate over keys matching pattern."""
        yield from self.keys(pattern, version=version)

    def delete_pattern(
        self,
        pattern: str,
        version: int | None = None,
        itersize: int | None = None,
    ) -> int:
        """Delete all keys matching pattern. Returns the number deleted.

        Deletes are batched into ``cache_key IN (...)`` statements of at most
        ``itersize`` keys (default 500) instead of one statement per key.
        """
        matched = self.keys(pattern, version=version)
        if not matched:
            return 0
        chunk_size = itersize if itersize and itersize > 0 else 500
        db = router.db_for_write(self.cache_model_class)
        conn = connections[db]
        quote = conn.ops.quote_name
        table = quote(self._get_table_name())
        deleted = 0
        with transaction.atomic(using=db), conn.cursor() as cursor:
            for offset in range(0, len(matched), chunk_size):
                chunk = [self._internal_key(k, version=version) for k in matched[offset : offset + chunk_size]]
                placeholders = ", ".join(["%s"] * len(chunk))
                cursor.execute(
                    f"DELETE FROM {table} WHERE {quote('cache_key')} IN ({placeholders})",  # noqa: S608
                    chunk,
                )
                deleted += max(cursor.rowcount, 0)
        return deleted

    # =========================================================================
    # Info
    # =========================================================================

    def info(self, section: str | None = None) -> dict[str, Any]:
        """Get DatabaseCache info in a Redis-INFO-shaped format for admin uniformity."""
        conn = self._get_connection()
        quote = conn.ops.quote_name
        table = quote(self._get_table_name())
        total_count = 0
        active_count = 0
        expiring_count = 0
        try:
            # On PostgreSQL a failed query poisons the surrounding transaction;
            # the savepoint keeps the caller's transaction usable.
            with transaction.atomic(using=conn.alias), conn.cursor() as cursor:
                cursor.execute(f"SELECT COUNT(*) FROM {table}")  # noqa: S608
                total_count = cursor.fetchone()[0]
                cursor.execute(
                    f"SELECT COUNT(*) FROM {table} WHERE {quote('expires')} > %s",  # noqa: S608
                    [_adapt_dt(conn, _now())],
                )
                active_count = cursor.fetchone()[0]
                # Redis reports ``expires`` as the number of keys that carry a
                # TTL, so exclude the ``datetime.max`` no-expiry sentinel.
                cursor.execute(
                    f"SELECT COUNT(*) FROM {table} "  # noqa: S608
                    f"WHERE {quote('expires')} > %s AND {quote('expires')} < %s",
                    [_adapt_dt(conn, _now()), _adapt_dt(conn, _no_expiry_dt())],
                )
                expiring_count = cursor.fetchone()[0]
        except Exception:
            logger.exception("DatabaseCache.info(): row-count query failed; reporting 0")
        return {
            "backend": "DatabaseCache",
            "server": {
                "redis_version": f"DatabaseCache ({conn.vendor})",
                "os": f"table: {self._get_table_name()}",
            },
            "keyspace": {
                "db0": {
                    "keys": active_count,
                    "expires": expiring_count,
                },
            },
            "stats": {
                "expired_keys": total_count - active_count,
            },
        }

    # =========================================================================
    # List Operations
    # =========================================================================

    @staticmethod
    def _coerce_list(key: str, current: Any) -> _List | None:
        """Return the stored RESP list, or None if the key is absent.

        Only values produced by ``lpush``/``rpush``/... qualify; a plain
        Python ``list`` stored via ``cache.set()`` is rejected.
        """
        if current is _MISSING:
            return None
        if not isinstance(current, _List):
            msg = f"WRONGTYPE Key {key!r} does not hold a list value."
            raise WrongTypeError(msg)
        return current

    def lpush(self, key: str, *values: Any, version: int | None = None) -> int:
        if not values:
            # Returning early leaves the row, its list and its expiry alone.
            return 0

        def transform(current: Any) -> tuple[Any, int]:
            existing: list[Any] = self._coerce_list(key, current) or []
            new_list = _List(list(reversed(values)) + existing)
            return new_list, len(new_list)

        return cast("int", self._atomic_compound(self._internal_key(key, version=version), transform))

    def rpush(self, key: str, *values: Any, version: int | None = None) -> int:
        if not values:
            # See :meth:`lpush`: no values, no write.
            return 0

        def transform(current: Any) -> tuple[Any, int]:
            existing: list[Any] = self._coerce_list(key, current) or []
            new_list = _List(existing + list(values))
            return new_list, len(new_list)

        return cast("int", self._atomic_compound(self._internal_key(key, version=version), transform))

    def lpop(self, key: str, count: int | None = None, version: int | None = None) -> Any | list[Any] | None:
        _validate_pop_count(count)

        def transform(current: Any) -> tuple[Any, Any | list[Any] | None]:
            existing = self._coerce_list(key, current)
            if not existing:
                return _DELETE if existing is not None else _MISSING, None
            n = count if count is not None else 1
            if n == 0:
                # Redis pops nothing and returns an empty array for ``count=0``.
                return _MISSING, []
            popped = existing[:n]
            remaining = _List(existing[n:])
            return (remaining or _DELETE), (popped if count is not None else popped[0])

        return self._atomic_compound(self._internal_key(key, version=version), transform)

    def rpop(self, key: str, count: int | None = None, version: int | None = None) -> Any | list[Any] | None:
        _validate_pop_count(count)

        def transform(current: Any) -> tuple[Any, Any | list[Any] | None]:
            existing = self._coerce_list(key, current)
            if not existing:
                return _DELETE if existing is not None else _MISSING, None
            n = count if count is not None else 1
            if n == 0:
                # ``existing[-0:]`` would be the whole list; Redis pops
                # nothing and returns an empty array for ``count=0``.
                return _MISSING, []
            popped = list(reversed(existing[-n:]))
            remaining = _List(existing[:-n]) if n < len(existing) else _List()
            return (remaining or _DELETE), (popped if count is not None else popped[0])

        return self._atomic_compound(self._internal_key(key, version=version), transform)

    def lrange(self, key: str, start: int, end: int, version: int | None = None) -> list[Any]:
        current = self._read(self._internal_key(key, version=version))
        existing = self._coerce_list(key, current)
        if not existing:
            return []
        length = len(existing)
        if start < 0:
            start = max(length + start, 0)
        if end < 0:
            end = length + end
        if start >= length or end < start:
            return []
        return existing[start : end + 1]

    def llen(self, key: str, version: int | None = None) -> int:
        existing = self._coerce_list(key, self._read(self._internal_key(key, version=version)))
        return 0 if existing is None else len(existing)

    def lrem(self, key: str, count: int, value: Any, version: int | None = None) -> int:
        def transform(current: Any) -> tuple[Any, int]:
            existing = self._coerce_list(key, current)
            if not existing:
                return _MISSING, 0
            removed = 0
            if count == 0:
                new_list = _List(item for item in existing if item != value)
                removed = len(existing) - len(new_list)
            elif count > 0:
                new_list = _List()
                for item in existing:
                    if item == value and removed < count:
                        removed += 1
                    else:
                        new_list.append(item)
            else:
                abs_count = abs(count)
                new_list = _List()
                for item in reversed(existing):
                    if item == value and removed < abs_count:
                        removed += 1
                    else:
                        new_list.append(item)
                new_list.reverse()
            if removed == 0:
                return _MISSING, 0
            return (new_list or _DELETE), removed

        return cast("int", self._atomic_compound(self._internal_key(key, version=version), transform))

    def ltrim(self, key: str, start: int, end: int, version: int | None = None) -> bool:
        def transform(current: Any) -> tuple[Any, bool]:
            existing = self._coerce_list(key, current)
            if existing is None:
                return _MISSING, True
            length = len(existing)
            s = max(length + start, 0) if start < 0 else start
            e = length + end if end < 0 else end
            if s >= length or e < s:
                return _DELETE, True
            trimmed = _List(existing[s : e + 1])
            return (trimmed or _DELETE), True

        return cast("bool", self._atomic_compound(self._internal_key(key, version=version), transform))

    def lindex(self, key: str, index: int, version: int | None = None) -> Any:
        existing = self._coerce_list(key, self._read(self._internal_key(key, version=version)))
        if not existing:
            return None
        try:
            return existing[index]
        except IndexError:
            return None

    def lset(self, key: str, index: int, value: Any, version: int | None = None) -> bool:
        def transform(current: Any) -> tuple[Any, bool]:
            existing = self._coerce_list(key, current)
            if not existing:
                msg = "no such key"
                raise ValueError(msg)
            try:
                existing[index] = value
            except IndexError:
                msg = "index out of range"
                raise ValueError(msg) from None
            return existing, True

        return cast("bool", self._atomic_compound(self._internal_key(key, version=version), transform))

    def linsert(self, key: str, where: str, pivot: Any, value: Any, version: int | None = None) -> int:
        _validate_linsert_where(where)

        def transform(current: Any) -> tuple[Any, int]:
            existing = self._coerce_list(key, current)
            if not existing:
                return _MISSING, 0
            try:
                idx = existing.index(pivot)
            except ValueError:
                return _MISSING, -1
            if where.upper() == "AFTER":
                idx += 1
            existing.insert(idx, value)
            return existing, len(existing)

        return cast("int", self._atomic_compound(self._internal_key(key, version=version), transform))

    def lpos(
        self,
        key: str,
        value: Any,
        rank: int | None = None,
        count: int | None = None,
        maxlen: int | None = None,
        version: int | None = None,
    ) -> int | list[int] | None:
        _validate_lpos_args(rank, count, maxlen)
        existing = self._coerce_list(key, self._read(self._internal_key(key, version=version)))
        if not existing:
            return [] if count is not None else None
        positions = _lpos_positions(existing, value, rank, maxlen)
        if count is not None:
            return positions if count == 0 else positions[:count]
        return positions[0] if positions else None

    # =========================================================================
    # Set Operations
    # =========================================================================

    @staticmethod
    def _coerce_set(key: str, current: Any) -> _Set | None:
        """Return the stored RESP set, or None if the key is absent.

        Only values produced by ``sadd``/``srem``/... qualify; a plain
        Python ``set`` stored via ``cache.set()`` is rejected.
        """
        if current is _MISSING:
            return None
        if not isinstance(current, _Set):
            msg = f"WRONGTYPE Key {key!r} does not hold a set value."
            raise WrongTypeError(msg)
        return current

    def sadd(self, key: str, *members: Any, version: int | None = None) -> int:
        def transform(current: Any) -> tuple[Any, int]:
            existing = self._coerce_set(key, current) or _Set()
            before = len(existing)
            existing.update(members)
            return existing, len(existing) - before

        return cast("int", self._atomic_compound(self._internal_key(key, version=version), transform))

    def srem(self, key: str, *members: Any, version: int | None = None) -> int:
        def transform(current: Any) -> tuple[Any, int]:
            existing = self._coerce_set(key, current)
            if not existing:
                return _MISSING, 0
            removed = len(existing.intersection(members))
            if removed == 0:
                return _MISSING, 0
            existing.difference_update(members)
            return (existing or _DELETE), removed

        return cast("int", self._atomic_compound(self._internal_key(key, version=version), transform))

    def scard(self, key: str, version: int | None = None) -> int:
        existing = self._coerce_set(key, self._read(self._internal_key(key, version=version)))
        return 0 if existing is None else len(existing)

    def sismember(self, key: str, member: Any, version: int | None = None) -> bool:
        existing = self._coerce_set(key, self._read(self._internal_key(key, version=version)))
        return False if existing is None else member in existing

    def smembers(self, key: str, version: int | None = None) -> _set[Any]:
        existing = self._coerce_set(key, self._read(self._internal_key(key, version=version)))
        return set() if existing is None else set(existing)

    def spop(self, key: str, count: int | None = None, version: int | None = None) -> Any | _set[Any] | None:
        _validate_pop_count(count)

        def transform(current: Any) -> tuple[Any, Any]:
            existing = self._coerce_set(key, current)
            if not existing:
                return _MISSING, (set() if count is not None else None)
            if count is None:
                member = random.choice(list(existing))  # noqa: S311
                existing.discard(member)
                return (existing or _DELETE), member
            n = min(count, len(existing))
            popped = set(random.sample(list(existing), n))
            existing.difference_update(popped)
            return (existing or _DELETE), popped

        return self._atomic_compound(self._internal_key(key, version=version), transform)

    def srandmember(self, key: str, count: int | None = None, version: int | None = None) -> Any | list[Any]:
        existing = self._coerce_set(key, self._read(self._internal_key(key, version=version)))
        if not existing:
            return [] if count is not None else None
        members = list(existing)
        if count is None:
            return random.choice(members)  # noqa: S311
        if count < 0:
            # Redis returns exactly ``|count|`` members, repeats allowed.
            return random.choices(members, k=-count)  # noqa: S311
        return random.sample(members, min(count, len(members)))

    def smismember(self, key: str, *members: Any, version: int | None = None) -> list[bool]:
        existing = self._coerce_set(key, self._read(self._internal_key(key, version=version)))
        if existing is None:
            return [False] * len(members)
        return [m in existing for m in members]

    def _collect_sets(self, keys: str | Sequence[str], version: int | None = None) -> list[_set[Any]]:
        """Read the named sets in one SELECT; missing and expired keys read empty."""
        if isinstance(keys, str):
            keys = [keys]
        internal_keys = [self._internal_key(k, version=version) for k in keys]
        found: dict[str, Any] = {}
        if internal_keys:
            conn = self._get_connection()
            quote = conn.ops.quote_name
            table = quote(self._get_table_name())
            placeholders = ", ".join(["%s"] * len(internal_keys))
            with conn.cursor() as cursor:
                cursor.execute(
                    f"SELECT {quote('cache_key')}, {quote('value')}, {quote('expires')} FROM {table} "  # noqa: S608
                    f"WHERE {quote('cache_key')} IN ({placeholders})",
                    internal_keys,
                )
                rows = cursor.fetchall()
            now = _now()
            for cache_key, raw_value, raw_expires in rows:
                expires_dt = _normalize_expires(raw_expires, conn)
                if expires_dt is not None and expires_dt > now:
                    found[cache_key] = self._decode_value(raw_value, conn)
        return [
            self._coerce_set(k, found.get(ik, _MISSING)) or set() for k, ik in zip(keys, internal_keys, strict=True)
        ]

    def sdiff(self, keys: str | Sequence[str], version: int | None = None) -> _set[Any]:
        sets = self._collect_sets(keys, version=version)
        if not sets:
            return set()
        result = set(sets[0])
        for s in sets[1:]:
            result = result - s
        return result

    def sinter(self, keys: str | Sequence[str], version: int | None = None) -> _set[Any]:
        sets = self._collect_sets(keys, version=version)
        if not sets:
            return set()
        result = set(sets[0])
        for s in sets[1:]:
            result = result & s
        return result

    def sunion(self, keys: str | Sequence[str], version: int | None = None) -> _set[Any]:
        result: _set[Any] = set()
        for s in self._collect_sets(keys, version=version):
            result |= s
        return result

    # =========================================================================
    # Hash Operations
    # =========================================================================

    @staticmethod
    def _coerce_hash(key: str, current: Any) -> _Hash | None:
        """Return the stored RESP hash, or None if the key is absent.

        Only values produced by ``hset``/``hdel``/... qualify; a plain
        Python ``dict`` (or a sorted set) is rejected.
        """
        if current is _MISSING:
            return None
        if not isinstance(current, _Hash):
            msg = f"WRONGTYPE Key {key!r} does not hold a hash value."
            raise WrongTypeError(msg)
        return current

    def hset(  # noqa: C901
        self,
        key: str,
        field: str | None = None,
        value: Any = None,
        version: int | None = None,
        mapping: Mapping[str, Any] | None = None,
        items: list[Any] | None = None,
    ) -> int:
        if items:
            _validate_hset_items(items)

        def transform(current: Any) -> tuple[Any, int]:
            existing = self._coerce_hash(key, current) or _Hash()
            added = 0
            if field is not None:
                if field not in existing:
                    added += 1
                existing[field] = value
            if mapping:
                for f, v in mapping.items():
                    if f not in existing:
                        added += 1
                    existing[f] = v
            if items:
                for i in range(0, len(items), 2):
                    f, v = items[i], items[i + 1]
                    if f not in existing:
                        added += 1
                    existing[f] = v
            return existing, added

        return cast("int", self._atomic_compound(self._internal_key(key, version=version), transform))

    def hdel(self, key: str, *fields: str, version: int | None = None) -> int:
        def transform(current: Any) -> tuple[Any, int]:
            existing = self._coerce_hash(key, current)
            if not existing:
                return _MISSING, 0
            removed = len({f for f in fields if f in existing})
            for f in fields:
                existing.pop(f, None)
            if removed == 0:
                return _MISSING, 0
            return (existing or _DELETE), removed

        return cast("int", self._atomic_compound(self._internal_key(key, version=version), transform))

    def hget(self, key: str, field: str, version: int | None = None) -> Any:
        existing = self._coerce_hash(key, self._read(self._internal_key(key, version=version)))
        return None if existing is None else existing.get(field)

    def hgetall(self, key: str, version: int | None = None) -> dict[str, Any]:
        existing = self._coerce_hash(key, self._read(self._internal_key(key, version=version)))
        return {} if existing is None else dict(existing)

    def hlen(self, key: str, version: int | None = None) -> int:
        existing = self._coerce_hash(key, self._read(self._internal_key(key, version=version)))
        return 0 if existing is None else len(existing)

    def hkeys(self, key: str, version: int | None = None) -> list[str]:
        existing = self._coerce_hash(key, self._read(self._internal_key(key, version=version)))
        return [] if existing is None else list(existing.keys())

    def hvals(self, key: str, version: int | None = None) -> list[Any]:
        existing = self._coerce_hash(key, self._read(self._internal_key(key, version=version)))
        return [] if existing is None else list(existing.values())

    def hexists(self, key: str, field: str, version: int | None = None) -> bool:
        existing = self._coerce_hash(key, self._read(self._internal_key(key, version=version)))
        return False if existing is None else field in existing

    def hmget(self, key: str, *fields: str, version: int | None = None) -> list[Any]:
        existing = self._coerce_hash(key, self._read(self._internal_key(key, version=version)))
        if existing is None:
            return [None] * len(fields)
        return [existing.get(f) for f in fields]

    def hsetnx(self, key: str, field: str, value: Any, version: int | None = None) -> bool:
        def transform(current: Any) -> tuple[Any, bool]:
            existing = self._coerce_hash(key, current) or _Hash()
            if field in existing:
                return _MISSING, False
            existing[field] = value
            return existing, True

        return cast("bool", self._atomic_compound(self._internal_key(key, version=version), transform))

    def hincrby(self, key: str, field: str, amount: int = 1, version: int | None = None) -> int:
        if not _is_int64(amount):
            raise ValueError(_NOT_AN_INTEGER)

        def transform(current: Any) -> tuple[Any, int]:
            existing = self._coerce_hash(key, current) or _Hash()
            value = existing.get(field, 0)
            if not _is_int64(value):
                msg = "hash value is not an integer"
                # ValueError, not TypeError: mirrors Redis's HINCRBY error,
                # matching the ValueError convention of ``lset``.
                raise ValueError(msg)
            existing[field] = _int64_sum(value, amount)
            return existing, existing[field]

        return cast("int", self._atomic_compound(self._internal_key(key, version=version), transform))

    def hincrbyfloat(self, key: str, field: str, amount: float = 1.0, version: int | None = None) -> float:
        def transform(current: Any) -> tuple[Any, float]:
            existing = self._coerce_hash(key, current) or _Hash()
            value = existing.get(field, 0)
            if isinstance(value, bool) or not isinstance(value, int | float):
                msg = "hash value is not a float"
                raise ValueError(msg)  # noqa: TRY004
            result = _float_sum(value, amount)
            # Redis stores 5200.0 as "5200", which HINCRBY and hget() take as an integer.
            existing[field] = int(result) if result.is_integer() else result
            return existing, result

        return cast("float", self._atomic_compound(self._internal_key(key, version=version), transform))

    # =========================================================================
    # Sorted Set Operations
    # =========================================================================

    @staticmethod
    def _coerce_zset(key: str, current: Any) -> _ZSet | None:
        """Return the stored RESP sorted set, or None if the key is absent.

        Only values produced by ``zadd``/``zincrby``/... qualify; a plain
        Python ``dict`` (or a hash) is rejected, so the hash/zset boundary
        raises ``WRONGTYPE`` in both directions.
        """
        if current is _MISSING:
            return None
        if not isinstance(current, _ZSet):
            msg = f"WRONGTYPE Key {key!r} does not hold a sorted set value."
            raise WrongTypeError(msg)
        return current

    @staticmethod
    def _sorted_members(zset: dict[Any, float]) -> list[tuple[Any, float]]:
        return sorted(zset.items(), key=lambda x: (x[1], str(x[0])))

    def zadd(
        self,
        key: str,
        mapping: Mapping[Any, float],
        *,
        nx: bool = False,
        xx: bool = False,
        ch: bool = False,
        gt: bool = False,
        lt: bool = False,
        version: int | None = None,
    ) -> int:
        _validate_zadd_flags(nx=nx, xx=xx, gt=gt, lt=lt)
        scored = {member: _as_score(score) for member, score in mapping.items()}

        def transform(current: Any) -> tuple[Any, int]:
            existing = self._coerce_zset(key, current) or _ZSet()
            changed = 0
            for member, score in scored.items():
                exists = member in existing
                if nx and exists:
                    continue
                if xx and not exists:
                    continue
                old_score = existing.get(member)
                if gt and old_score is not None and score <= old_score:
                    continue
                if lt and old_score is not None and score >= old_score:
                    continue
                if ch:
                    if old_score != score:
                        changed += 1
                elif not exists:
                    changed += 1
                existing[member] = score
            return existing, changed

        return cast("int", self._atomic_compound(self._internal_key(key, version=version), transform))

    def zcard(self, key: str, version: int | None = None) -> int:
        existing = self._coerce_zset(key, self._read(self._internal_key(key, version=version)))
        return 0 if existing is None else len(existing)

    def zscore(self, key: str, member: Any, version: int | None = None) -> float | None:
        existing = self._coerce_zset(key, self._read(self._internal_key(key, version=version)))
        return None if existing is None else existing.get(member)

    def zrank(self, key: str, member: Any, version: int | None = None) -> int | None:
        existing = self._coerce_zset(key, self._read(self._internal_key(key, version=version)))
        if existing is None or member not in existing:
            return None
        for i, (m, _) in enumerate(self._sorted_members(existing)):
            if m == member:
                return i
        return None

    def zrevrank(self, key: str, member: Any, version: int | None = None) -> int | None:
        existing = self._coerce_zset(key, self._read(self._internal_key(key, version=version)))
        if existing is None or member not in existing:
            return None
        for i, (m, _) in enumerate(reversed(self._sorted_members(existing))):
            if m == member:
                return i
        return None

    def zrange(
        self,
        key: str,
        start: int,
        end: int,
        *,
        withscores: bool = False,
        version: int | None = None,
    ) -> list[Any] | list[tuple[Any, float]]:
        existing = self._coerce_zset(key, self._read(self._internal_key(key, version=version)))
        if not existing:
            return []
        sorted_members = self._sorted_members(existing)
        length = len(sorted_members)
        s = max(length + start, 0) if start < 0 else start
        e = length + end if end < 0 else end
        if s >= length or e < s:
            return []
        sliced = sorted_members[s : e + 1]
        return sliced if withscores else [m for m, _ in sliced]

    def zrevrange(
        self,
        key: str,
        start: int,
        end: int,
        *,
        withscores: bool = False,
        version: int | None = None,
    ) -> list[Any] | list[tuple[Any, float]]:
        existing = self._coerce_zset(key, self._read(self._internal_key(key, version=version)))
        if not existing:
            return []
        sorted_members = list(reversed(self._sorted_members(existing)))
        length = len(sorted_members)
        s = max(length + start, 0) if start < 0 else start
        e = length + end if end < 0 else end
        if s >= length or e < s:
            return []
        sliced = sorted_members[s : e + 1]
        return sliced if withscores else [m for m, _ in sliced]

    def zrangebyscore(
        self,
        key: str,
        min_score: float | str,
        max_score: float | str,
        *,
        withscores: bool = False,
        start: int | None = None,
        num: int | None = None,
        version: int | None = None,
    ) -> list[Any] | list[tuple[Any, float]]:
        filtered = self._zrange_by_score(key, min_score, max_score, start, num, version, reverse=False)
        return filtered if withscores else [m for m, _ in filtered]

    def zrevrangebyscore(
        self,
        key: str,
        max_score: float | str,
        min_score: float | str,
        *,
        withscores: bool = False,
        start: int | None = None,
        num: int | None = None,
        version: int | None = None,
    ) -> list[Any] | list[tuple[Any, float]]:
        filtered = self._zrange_by_score(key, min_score, max_score, start, num, version, reverse=True)
        return filtered if withscores else [m for m, _ in filtered]

    def _zrange_by_score(
        self,
        key: str,
        min_score: float | str,
        max_score: float | str,
        start: int | None,
        num: int | None,
        version: int | None,
        *,
        reverse: bool,
    ) -> list[tuple[Any, float]]:
        backend = self.__class__.__name__
        lo = _score_bound(min_score, backend)
        hi = _score_bound(max_score, backend)
        existing = self._coerce_zset(key, self._read(self._internal_key(key, version=version)))
        if not existing:
            return []
        filtered = [(m, s) for m, s in self._sorted_members(existing) if lo <= s <= hi]
        if reverse:
            filtered.reverse()
        return _apply_zrange_limit(filtered, start, num)

    def zrem(self, key: str, *members: Any, version: int | None = None) -> int:
        def transform(current: Any) -> tuple[Any, int]:
            existing = self._coerce_zset(key, current)
            if not existing:
                return _MISSING, 0
            removed = len({m for m in members if m in existing})
            for m in members:
                existing.pop(m, None)
            if removed == 0:
                return _MISSING, 0
            return (existing or _DELETE), removed

        return cast("int", self._atomic_compound(self._internal_key(key, version=version), transform))

    def zincrby(self, key: str, amount: float, member: Any, version: int | None = None) -> float:
        delta = _as_score(amount)

        def transform(current: Any) -> tuple[Any, float]:
            existing = self._coerce_zset(key, current) or _ZSet()
            existing[member] = _as_incremented_score(existing.get(member, 0.0), delta)
            return existing, existing[member]

        return cast("float", self._atomic_compound(self._internal_key(key, version=version), transform))

    def zcount(
        self,
        key: str,
        min_score: float | str,
        max_score: float | str,
        version: int | None = None,
    ) -> int:
        backend = self.__class__.__name__
        lo = _score_bound(min_score, backend)
        hi = _score_bound(max_score, backend)
        existing = self._coerce_zset(key, self._read(self._internal_key(key, version=version)))
        if not existing:
            return 0
        return sum(1 for s in existing.values() if lo <= s <= hi)

    def zpopmin(self, key: str, count: int | None = None, version: int | None = None) -> list[tuple[Any, float]]:
        _validate_pop_count(count)

        def transform(current: Any) -> tuple[Any, list[tuple[Any, float]]]:
            existing = self._coerce_zset(key, current)
            if not existing:
                return _MISSING, []
            sorted_members = self._sorted_members(existing)
            n = 1 if count is None else count
            popped = sorted_members[:n]
            if not popped:
                return _MISSING, []
            for m, _ in popped:
                del existing[m]
            return (existing or _DELETE), popped

        return cast(
            "list[tuple[Any, float]]",
            self._atomic_compound(self._internal_key(key, version=version), transform),
        )

    def zpopmax(self, key: str, count: int | None = None, version: int | None = None) -> list[tuple[Any, float]]:
        _validate_pop_count(count)

        def transform(current: Any) -> tuple[Any, list[tuple[Any, float]]]:
            existing = self._coerce_zset(key, current)
            if not existing:
                return _MISSING, []
            sorted_members = list(reversed(self._sorted_members(existing)))
            n = 1 if count is None else count
            popped = sorted_members[:n]
            if not popped:
                return _MISSING, []
            for m, _ in popped:
                del existing[m]
            return (existing or _DELETE), popped

        return cast(
            "list[tuple[Any, float]]",
            self._atomic_compound(self._internal_key(key, version=version), transform),
        )

    def zmscore(self, key: str, *members: Any, version: int | None = None) -> list[float | None]:
        existing = self._coerce_zset(key, self._read(self._internal_key(key, version=version)))
        if existing is None:
            return [None] * len(members)
        return [existing.get(m) for m in members]

    def zremrangebyscore(
        self,
        key: str,
        min_score: float | str,
        max_score: float | str,
        version: int | None = None,
    ) -> int:
        backend = self.__class__.__name__
        lo = _score_bound(min_score, backend)
        hi = _score_bound(max_score, backend)

        def transform(current: Any) -> tuple[Any, int]:
            existing = self._coerce_zset(key, current)
            if not existing:
                return _MISSING, 0
            to_remove = [m for m, s in existing.items() if lo <= s <= hi]
            for m in to_remove:
                del existing[m]
            if not to_remove:
                return _MISSING, 0
            return (existing or _DELETE), len(to_remove)

        return cast("int", self._atomic_compound(self._internal_key(key, version=version), transform))

    def zremrangebyrank(self, key: str, start: int, end: int, version: int | None = None) -> int:
        def transform(current: Any) -> tuple[Any, int]:
            existing = self._coerce_zset(key, current)
            if not existing:
                return _MISSING, 0
            sorted_members = self._sorted_members(existing)
            length = len(sorted_members)
            s = max(length + start, 0) if start < 0 else start
            e = length + end if end < 0 else end
            if s >= length or e < s:
                return _MISSING, 0
            to_remove = sorted_members[s : e + 1]
            for m, _ in to_remove:
                del existing[m]
            return (existing or _DELETE), len(to_remove)

        return cast("int", self._atomic_compound(self._internal_key(key, version=version), transform))

    # =========================================================================
    # Async surface
    # =========================================================================
    # DatabaseCache reads and writes a real DB, so each ``a*`` wrapper offloads
    # the sync call to a thread via ``sync_to_async`` to avoid blocking the
    # event loop. ``thread_sensitive=True`` keeps successive DB calls on the
    # same connection (Django connections are thread-local). When Django gains
    # native async DB-cursor APIs, we'll swap each ``await sync_to_async(...)``
    # for a real async query without touching the public surface.

    # Django 6.0's ``BaseCache`` composes these from ``aget``/``aset``/``adelete``
    # (6.1 routes to an overridden sync twin), which would bypass the overrides above.
    async def ahas_key(self, key: str, version: int | None = None) -> bool:
        return await sync_to_async(self.has_key, thread_sensitive=True)(key, version=version)

    async def aincr(self, key: str, delta: int = 1, version: int | None = None) -> int:
        return await sync_to_async(self.incr, thread_sensitive=True)(key, delta=delta, version=version)

    async def adecr(self, key: str, delta: int = 1, version: int | None = None) -> int:
        return await sync_to_async(self.incr, thread_sensitive=True)(key, -delta, version=version)

    async def aget_many(self, keys: Iterable[str], version: int | None = None) -> dict[str, Any]:
        return await sync_to_async(self.get_many, thread_sensitive=True)(keys, version=version)

    async def adelete_many(self, keys: Iterable[str], version: int | None = None) -> int:  # ty: ignore[incompatible-method-override]
        return await sync_to_async(self.delete_many, thread_sensitive=True)(keys, version=version)

    async def aincr_version(self, key: str, delta: int = 1, version: int | None = None) -> int:
        return await sync_to_async(self.incr_version, thread_sensitive=True)(key, delta=delta, version=version)

    async def adecr_version(self, key: str, delta: int = 1, version: int | None = None) -> int:
        return await sync_to_async(self.incr_version, thread_sensitive=True)(key, -delta, version=version)

    async def attl(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.ttl, thread_sensitive=True)(*args, **kwargs)

    async def atype(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.type, thread_sensitive=True)(*args, **kwargs)

    async def apersist(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.persist, thread_sensitive=True)(*args, **kwargs)

    async def aexpire(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.expire, thread_sensitive=True)(*args, **kwargs)

    async def akeys(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.keys, thread_sensitive=True)(*args, **kwargs)

    async def ascan(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.scan, thread_sensitive=True)(*args, **kwargs)

    async def aiter_keys(self, *args: Any, **kwargs: Any) -> Any:
        # ``iter_keys`` walks a list snapshot, so materializing it once in the
        # worker thread and yielding from the coroutine costs nothing extra.
        items = await sync_to_async(lambda: list(self.iter_keys(*args, **kwargs)), thread_sensitive=True)()
        for item in items:
            yield item

    async def adelete_pattern(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.delete_pattern, thread_sensitive=True)(*args, **kwargs)

    async def alpush(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.lpush, thread_sensitive=True)(*args, **kwargs)

    async def arpush(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.rpush, thread_sensitive=True)(*args, **kwargs)

    async def alpop(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.lpop, thread_sensitive=True)(*args, **kwargs)

    async def arpop(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.rpop, thread_sensitive=True)(*args, **kwargs)

    async def alrange(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.lrange, thread_sensitive=True)(*args, **kwargs)

    async def allen(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.llen, thread_sensitive=True)(*args, **kwargs)

    async def alrem(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.lrem, thread_sensitive=True)(*args, **kwargs)

    async def altrim(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.ltrim, thread_sensitive=True)(*args, **kwargs)

    async def alindex(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.lindex, thread_sensitive=True)(*args, **kwargs)

    async def alset(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.lset, thread_sensitive=True)(*args, **kwargs)

    async def alinsert(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.linsert, thread_sensitive=True)(*args, **kwargs)

    async def alpos(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.lpos, thread_sensitive=True)(*args, **kwargs)

    async def asadd(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.sadd, thread_sensitive=True)(*args, **kwargs)

    async def asrem(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.srem, thread_sensitive=True)(*args, **kwargs)

    async def ascard(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.scard, thread_sensitive=True)(*args, **kwargs)

    async def asismember(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.sismember, thread_sensitive=True)(*args, **kwargs)

    async def asmembers(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.smembers, thread_sensitive=True)(*args, **kwargs)

    async def aspop(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.spop, thread_sensitive=True)(*args, **kwargs)

    async def asrandmember(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.srandmember, thread_sensitive=True)(*args, **kwargs)

    async def asmismember(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.smismember, thread_sensitive=True)(*args, **kwargs)

    async def asdiff(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.sdiff, thread_sensitive=True)(*args, **kwargs)

    async def asinter(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.sinter, thread_sensitive=True)(*args, **kwargs)

    async def asunion(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.sunion, thread_sensitive=True)(*args, **kwargs)

    async def ahset(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.hset, thread_sensitive=True)(*args, **kwargs)

    async def ahdel(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.hdel, thread_sensitive=True)(*args, **kwargs)

    async def ahget(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.hget, thread_sensitive=True)(*args, **kwargs)

    async def ahgetall(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.hgetall, thread_sensitive=True)(*args, **kwargs)

    async def ahlen(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.hlen, thread_sensitive=True)(*args, **kwargs)

    async def ahkeys(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.hkeys, thread_sensitive=True)(*args, **kwargs)

    async def ahvals(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.hvals, thread_sensitive=True)(*args, **kwargs)

    async def ahexists(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.hexists, thread_sensitive=True)(*args, **kwargs)

    async def ahmget(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.hmget, thread_sensitive=True)(*args, **kwargs)

    async def ahsetnx(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.hsetnx, thread_sensitive=True)(*args, **kwargs)

    async def ahincrby(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.hincrby, thread_sensitive=True)(*args, **kwargs)

    async def ahincrbyfloat(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.hincrbyfloat, thread_sensitive=True)(*args, **kwargs)

    async def azadd(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.zadd, thread_sensitive=True)(*args, **kwargs)

    async def azcard(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.zcard, thread_sensitive=True)(*args, **kwargs)

    async def azscore(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.zscore, thread_sensitive=True)(*args, **kwargs)

    async def azrank(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.zrank, thread_sensitive=True)(*args, **kwargs)

    async def azrevrank(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.zrevrank, thread_sensitive=True)(*args, **kwargs)

    async def azrange(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.zrange, thread_sensitive=True)(*args, **kwargs)

    async def azrevrange(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.zrevrange, thread_sensitive=True)(*args, **kwargs)

    async def azrangebyscore(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.zrangebyscore, thread_sensitive=True)(*args, **kwargs)

    async def azrevrangebyscore(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.zrevrangebyscore, thread_sensitive=True)(*args, **kwargs)

    async def azrem(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.zrem, thread_sensitive=True)(*args, **kwargs)

    async def azincrby(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.zincrby, thread_sensitive=True)(*args, **kwargs)

    async def azcount(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.zcount, thread_sensitive=True)(*args, **kwargs)

    async def azpopmin(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.zpopmin, thread_sensitive=True)(*args, **kwargs)

    async def azpopmax(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.zpopmax, thread_sensitive=True)(*args, **kwargs)

    async def azmscore(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.zmscore, thread_sensitive=True)(*args, **kwargs)

    async def azremrangebyrank(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.zremrangebyrank, thread_sensitive=True)(*args, **kwargs)

    async def azremrangebyscore(self, *args: Any, **kwargs: Any) -> Any:
        return await sync_to_async(self.zremrangebyscore, thread_sensitive=True)(*args, **kwargs)
