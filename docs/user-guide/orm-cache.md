# ORM Cache

`django_cachex.orm` caches the results of Django ORM queries on PostgreSQL and SQLite. A write to a table invalidates every cached query that read it, in every process. The app is derived from [django-cachalot](https://github.com/noripyt/django-cachalot) 2.9.1. For moving from cachalot, see [Migrating from django-cachalot](../migration.md#from-django-cachalot).

Add the app to `INSTALLED_APPS`:

```python
INSTALLED_APPS = [
    # ...
    "django_cachex.orm",
]

CACHES = {
    "default": {
        "BACKEND": "django_cachex.cache.ValkeyCache",
        "LOCATION": "valkey://127.0.0.1:6379/1",
    },
}

CACHEX_ORM = {
    "CACHE": "default",
    "TIMEOUT": 3600,
}
```

Every process that writes to the database must run with the app installed.

## Caches and databases

The ORM cache works with these cache backends:

- The Redis and Valkey backends: standalone, Sentinel and Cluster on redis-py and valkey-py, standalone and Cluster on valkey-glide.
- `LocMemCache`, Django's or django-cachex's. It keeps everything in the process, so a write in one process does not invalidate the others. Use it for tests and single-process setups.

Other backends, such as Memcached, `DatabaseCache` or Django's own `RedisCache`, cache nothing (`cachex_orm.W001`).

With [client tracking](client-tracking.md) on the cache alias, each process keeps local copies of the results and generations it read, and a lookup whose keys all have copies sends no command.

The cache's serializer must bring results back with their Python types, such as `Decimal`, `datetime` and tuples. The default pickle serializer does, and the JSON and MsgPack serializers fail the `cachex_orm.E004` check. Any compressor works.

Only PostgreSQL and SQLite databases are cached.

## Settings

All settings live in the `CACHEX_ORM` dict, with upper-case keys. An unknown key is the `cachex_orm.W004` warning.

| Key | Default | Description |
|-----|---------|-------------|
| `ENABLED` | `True` | Serve and store query results. Writes invalidate the cache even while it is `False`. |
| `CACHE` | `"default"` | Cache alias of the ORM cache. |
| `DATABASES` | `"supported_only"` | Aliases whose queries are cached: `"supported_only"` for every PostgreSQL and SQLite alias except replicas (aliases with a `TEST["MIRROR"]`), or a list, tuple or set of aliases. |
| `TIMEOUT` | the cache's default timeout | Seconds a result is kept. `None` keeps it until the cache evicts it, even after a write (see [Eviction](#eviction)). |
| `ONLY_CACHABLE_TABLES` | `()` | If set, only queries whose tables are all listed are cached. |
| `UNCACHABLE_TABLES` | `()` | Queries reading one of these tables are not cached, and writes to them invalidate only the other tables that the writes change, such as through a trigger (see [Triggers](#triggers)). `django_migrations` is never cached. |
| `ADDITIONAL_TABLES` | `()` | Tables no model covers, to look for in raw SQL. |
| `WRITE_DEPENDENTS` | `{}` | Maps a table to tables that a write to it also changes and that the ORM cache does not find in its triggers (see [Triggers](#triggers)). |
| `FINAL_SQL_CHECK` | `False` | Also search the final SQL of every query for table names in double quotes, such as those in a `Func` template. |
| `QUERY_KEYGEN` | `"django_cachex.orm.utils.readable_query_key"` | Callable, or its dotted path, that builds the key of a query's result (see [Cache keys](#cache-keys)). |
| `TABLE_KEYGEN` | `"django_cachex.orm.utils.readable_table_key"` | Callable, or its dotted path, that builds the key of a table's generation (see [Cache keys](#cache-keys)). |

## What is cached

Queries the ORM compiles, such as querysets, `get()`, `count()`, `aggregate()` and their async forms, are cached when all the tables they read are cachable. A result is cached per database, SQL and parameters. The values of an `__in` filter are sorted before the query runs, so one set of values gets one result in any order, such as the order of the parent rows a `prefetch_related()` passes. `__in` filters in subqueries, annotations and `FilteredRelation()` conditions keep their order.

These are not cached:

- `select_for_update()` and `explain()`.
- Queries ordered by `"?"`.
- Queries calling `Now()`, `TransactionNow()`, `Random()`, `UUID4()`, `UUID7()` or `RandomUUID()` anywhere, subqueries included.
- The results of `iterator()` and `aiterator()`, unless the database sets `DISABLE_SERVER_SIDE_CURSORS`. They still return the stored result of the same query: `Order.objects.iterator()` after `list(Order.objects.all())` sends no query.
- Queries holding an expression without `get_source_expressions()`.
- Queries with a parameter the cache key cannot represent exactly, such as JSON, binary and range parameters under psycopg2.
- Raw SQL through `cursor.execute()` and `Manager.raw()`.
- Inside a transaction, queries reading a table it has written.

The ORM cache does not search SQL you write for functions, so it caches a query with `RawSQL("now()")` or `Func(function="NOW")`. Run such queries inside [`orm_cache_disabled()`](#orm_cache_disabled).

## How invalidation works

Every table has a generation in the cache, and every committed write to the table changes it. A result is stored with the generations of the tables it read and served only while all of them are unchanged.

A write changes the generations of its tables twice: right before the statement under autocommit, or before the `COMMIT` inside a transaction, and again right after it. The first change drops the results stored before the write, and a write whose first change fails does not run (see [Failures](#failures)). The second change drops the results that queries read while the write ran. Between the commit and the second change, about one round trip to the cache, other processes can still be served those results, which show the tables as they were before the write. The write returns, and its `on_commit()` hooks run, only after the second change, so queries that run after the write returns, in the same process or in a task it starts, get the new rows.

With [client tracking](client-tracking.md), the writing process still gets the new rows after the write returns. Another process gets them after the server's invalidation of the second change reaches it, about one network delay after that change. The invalidation normally arrives well before a task message reaches a worker, and the new rows show at most `max_staleness` after the change.

Without [client tracking](client-tracking.md), a cached read costs one round trip to the cache, an `MGET` of the generations and the result, and a miss two. With it, a lookup whose keys all have copies sends no command, and any other lookup takes one round trip. A write under autocommit, or the commit of a transaction that wrote, costs two. Reads go to the primary even when the cache alias lists replicas, since a replica can lag behind a write. On a redis-py or valkey-py cluster, `read_from_replicas` or a `load_balancing_strategy` in the alias's `OPTIONS` sends them to replicas, which can serve the old rows until they have caught up with a write.

### Triggers

A database trigger can write to tables that the statement does not name. For example, a trigger on `shop_orderline` that updates `shop_order.total` changes `shop_order` on a write to `shop_orderline`. The ORM cache reads the triggers of each cached database, including those that django-pgtrigger and django-pghistory install, and finds the tables that each trigger writes with `UPDATE`, `INSERT INTO`, `DELETE FROM`, `MERGE INTO` or `TRUNCATE`. An ORM write or a raw SQL write to the trigger's table invalidates those tables too, and so does a delete that reaches the table through a database-level `on_delete`. Any write to the table does, even one that the trigger ignores, such as an insert when the trigger runs on delete. The tables that the triggers on those tables write are included, and so on. A write to a table in `UNCACHABLE_TABLES` still invalidates the tables that its triggers write. Inside a transaction, queries on those tables go to the database after such a write, so they read the rows that the trigger wrote.

Each process reads the triggers of a database at its first write to it, with one query on the catalog (`pg_trigger` and `pg_proc` on PostgreSQL, `sqlite_master` on SQLite). The query does not show in `connection.queries`, so `assertNumQueries()` does not count it. The process reads the triggers again after a change of `CACHEX_ORM` or `DATABASES`, and after a statement through Django's connection that creates, alters or drops a trigger or a function, such as a migration that adds a trigger. Other processes keep the triggers that they read until they restart, so restart them after such a migration, as a deploy does.

The ORM cache does not find SQL built with `EXECUTE`, writes in the functions that a trigger function calls, or rules. List the tables that they write in `WRITE_DEPENDENTS`, which a write follows like the triggers:

```python
CACHEX_ORM = {
    "WRITE_DEPENDENTS": {
        "shop_orderline": ["shop_order"],
    },
}
```

A comment or a string in a trigger function that reads like a write, such as `-- update shop_order later`, makes writes to the trigger's table invalidate the table that it names. [`invalidate()`](#invalidate) does not add the tables that triggers write.

### Cache keys

A result is stored under `orm:{<database alias>}:q:<query key>:<result type>`, a result of an [`orm_cached()`](#orm_cached) function under `orm:{<database alias>}:d:<function key>`, and the generation of a table under `orm:{<database alias>}:g:<table key>`, both under the cache alias's `KEY_PREFIX` and `VERSION`. The database alias is the hash tag, so on a cluster all keys of one database live on one shard. The keys name database aliases, not databases. Projects or environments sharing a cache server need distinct `KEY_PREFIX`es or database numbers, or each serves the results the other read.

By default the query key is the sorted names of the tables the query reads, joined with `.`, then `:` and the SHA-1 digest of the database alias, SQL and parameters. Past 100 characters, the names that do not fit are left out and counted, as in `shop_customer.+3more`. The table key is the table name:

```text
orm:{default}:q:shop_customer.shop_order:3f2a9c...:multi
orm:{default}:g:shop_order
```

`QUERY_KEYGEN` and `TABLE_KEYGEN` take a callable, or its dotted path, that builds these keys instead. Both are called with keyword arguments and return a `str`:

- `QUERY_KEYGEN(*, compiler, tables, digest)` returns the query key. `compiler` is the `SQLCompiler` of the query, already compiled, `tables` a `frozenset` of the names of the tables it reads, and `digest` the SHA-1 hex digest of the database alias, SQL and parameters. The SQL is the SQL that runs, with its `__in` values sorted. The ORM cache appends the result type itself.
- `TABLE_KEYGEN(*, db_alias, table)` returns the table key, for reads, writes, `invalidate()` and `table_generations()`.

A custom keygen must follow these rules:

- A table key depends on `db_alias` and `table` only, and is the same in every process and request. A key that also depends on the tenant of a request lets a write by one tenant leave the other tenants' results of a shared table stale.
- Queries with different digests get different keys. Anything a query key adds, such as a tenant id, only splits entries further.
- Tables can share a key. A write to one of them then invalidates the results of all of them.
- `QUERY_KEYGEN` can raise `django_cachex.orm.utils.UncachableQuery` to leave a query uncached. Any other exception from either keygen propagates: a query, `invalidate()` or `table_generations()` fails with it, and a write behaves as one that cannot reach the cache (see [Failures](#failures)).
- While processes run with different table keygens, each misses the writes of the others. Run `invalidate_orm_cache` after they all run the same one.

This table keygen keeps the table keys of django-cachex 0.12.1 and earlier:

```python
# myproject/cache_keys.py
from hashlib import sha1


def hashed_table_key(*, db_alias: str, table: str) -> str:
    return sha1(f"{db_alias}:{table}".encode(), usedforsecurity=False).hexdigest()
```

```python
CACHEX_ORM = {"TABLE_KEYGEN": "myproject.cache_keys.hashed_table_key"}
```

This query keygen adds the django-tenants schema to the query key, so tenants do not share results (see [Limits](#limits)):

```python
# myproject/cache_keys.py
from django_cachex.orm.utils import readable_query_key


def tenant_query_key(*, compiler, tables, digest):
    query_key = readable_query_key(compiler=compiler, tables=tables, digest=digest)
    return f"{compiler.connection.schema_name}:{query_key}"
```

```python
CACHEX_ORM = {"QUERY_KEYGEN": "myproject.cache_keys.tenant_query_key"}
```

The table keys stay the same in every schema, so a write to a table in one schema invalidates that table's results in all of them. Give the ORM cache an alias without a tenant-aware `KEY_FUNCTION` such as `django_tenants.cache.make_key`, which would put the tenant into the table keys too.

### Eviction

A write does not delete the results it invalidates, so they stay in the cache until they expire or are evicted. What a full Redis or Valkey server evicts depends on its `maxmemory-policy`:

- `volatile-*` policies evict only keys with an expiry, which only results with a `TIMEOUT` have. Set a `TIMEOUT` with them, or they act like `noeviction`.
- `allkeys-*` policies also evict generations, which is safe: an evicted generation comes back as a new value, which no stored result matches.
- Under `noeviction`, the default, a full server refuses writes, so every database write to a cached table fails with `InvalidationError` until memory is freed.

## Transactions

The ORM cache assumes that every query in a transaction reads the rows committed before the query started. That holds for `READ COMMITTED`, PostgreSQL's default and the level Django assumes, and for SQLite with its default rollback journal.

Under `REPEATABLE READ` and `SERIALIZABLE`, a transaction reads a snapshot taken at its first query, and the ORM cache can serve it rows committed after that snapshot. The ORM cache also stores what the transaction reads from the snapshot. If a write committed after the snapshot, other processes get those old rows until the next write to their tables or until they expire. On SQLite in WAL mode, a transaction reads a snapshot too, unless the `transaction_mode` option is `"IMMEDIATE"` or `"EXCLUSIVE"`.

Run such transactions inside [`orm_cache_disabled()`](#orm_cache_disabled), which sends their queries to the database and still lets their writes invalidate the cache:

```python
with orm_cache_disabled(), transaction.atomic():
    with connection.cursor() as cursor:
        cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
    orders = list(Order.objects.filter(status="open"))
```

The ORM cache does not read the isolation level, from the `isolation_level` option or from SQL. Leave a database whose `isolation_level` option is `REPEATABLE READ` or `SERIALIZABLE` out of `DATABASES`.

## Failures

A write that cannot change the generations of its tables before it runs, for example because the cache server is down, raises `django_cachex.orm.exceptions.InvalidationError` before the statement or `COMMIT` runs. The error is a `DatabaseError`, so `atomic()` rolls the transaction back. To keep writing through a cache outage, set `CACHEX_ORM["ENABLED"] = False`. A write that cannot reach the cache then logs a warning and goes ahead. Run `invalidate_orm_cache` before enabling it again.

If the change after the write fails, or the process dies between the commit and that change, results that other processes read while the write ran can be served until the next write to one of their tables or until they expire. A failed lookup or store, or a failed change after a write, logs a warning to the `django_cachex.orm` logger and does not raise.

## API

```python
from django_cachex.orm.api import invalidate, orm_cache_disabled, orm_cached, table_generations
```

### invalidate()

`invalidate(*tables_or_models, cache_alias=None, db_alias=None)` invalidates the cached queries of the given tables, models or `"app_label.ModelName"` strings, or of every table when none are given. It does not add the tables that [triggers](#triggers) on them write: name those too. `cache_alias` and `db_alias` narrow it to one cache or database. Call it after changing data the ORM cache cannot see, such as a bulk load through another client.

If a cache cannot be reached, it still invalidates the others, then raises one `InvalidationError` naming the caches and databases that failed.

### orm_cache_disabled()

```python
with orm_cache_disabled():
    orders = list(Order.objects.filter(status="open"))
```

Queries in the block run against the database, and writes in it still invalidate the cache. It applies to the current thread or asyncio task.

### table_generations()

`table_generations(*tables_or_models, db_alias="default")` returns the current generations of the given tables as a tuple of strings. With [client tracking](client-tracking.md), the generations come from the process's copies, at most `max_staleness` behind, and show its own writes after they return. Every committed write to one of the tables changes the tuple, so a value computed from the tables can be cached under it. [`orm_cached()`](#orm_cached) does this for the results of a function:

```python
from django.core.cache import cache
from django_cachex.orm.api import table_generations


def open_order_total():
    generations = table_generations(Order, OrderLine)
    if generations is None:
        return compute_open_order_total()
    key = "open-order-total:" + ":".join(generations)
    total = cache.get(key)
    if total is None:
        total = compute_open_order_total()
        cache.set(key, total, timeout=3600)
    return total
```

Read the generations before computing the value, and name every table the computation reads. `table_generations()` returns `None` when a value computed now must not be cached:

- When the ORM cache is disabled or would not cache a query of these tables.
- Inside a transaction that has written one of the tables.
- When the generations cannot be read from the cache. A warning is logged.

Called without a table or model, it raises `TypeError`.

### orm_cached()

`orm_cached(*tables_or_models, db_alias="default", version=0, sets=())` stores the results of the decorated function in the ORM cache until a write changes one of the given tables. A result is stored as a query result is, with the generations of the declared tables, so every process shares it. A hit is one `MGET` of the generations and the result, as for a cached query. It runs no query and builds no model instance, and with [client tracking](client-tracking.md) it sends no command.

Put the data that a page needs into a function that returns plain values, and look the values up in the loop instead of querying once per row:

```python
from django_cachex.orm.api import orm_cached


@orm_cached(Category)
def child_names_by_parent():
    names = {}
    for parent_id, name in Category.objects.exclude(parent=None).order_by("name").values_list("parent_id", "name"):
        names.setdefault(parent_id, []).append(name)
    return {parent_id: tuple(group) for parent_id, group in names.items()}


def render(parents):
    names = child_names_by_parent()
    return [(parent.name, names.get(parent.pk, ())) for parent in parents]
```

A function with arguments stores one result per set of arguments. Declare every table that the function reads, including the through table of a many-to-many relation:

```python
@orm_cached(Tag, Category.tags.through)
def tag_names(category_id: int) -> tuple[str, ...]:
    return tuple(Tag.objects.filter(categories__id=category_id).order_by("name").values_list("name", flat=True))
```

- `tables_or_models`: models, `"app_label.ModelName"` strings or table names, as `table_generations()` takes them. At least one is required.
- `db_alias`: the database that the function reads.
- `version`: an int or a string in the key. Change it when the results change for a reason that the function's own code does not show, such as a change in a function that it calls.
- `sets`: the names of parameters whose arguments the function gets as frozensets.

Name a parameter in `sets` when it takes a collection whose order and duplicates do not matter, such as primary keys. Its argument becomes a frozenset before the key is built and the function runs, so a caller can pass a list, a set or a generator, and every order of the same items shares one result. A string raises `TypeError`, since its characters would become the items:

```python
@orm_cached(Category, sets=("ids",))
def category_names(ids: frozenset[int]) -> tuple[tuple[int, str], ...]:
    return tuple(Category.objects.filter(pk__in=ids).order_by("pk").values_list("pk", "name"))


category_names([child.category_id for child in children])
```

A result is stored under `orm:{<database alias>}:d:<module>.<qualified name>:<hash>:(<arguments>)`, for `TIMEOUT`. The hash covers the function's code and parameter names, its defaults, the values it closes over and `version`, so the results of changed code and those of the old code in a process that still runs it are kept apart. Functions that one factory makes with different closure values are kept apart too. A closure value whose `repr()` holds its address, such as another function, gives each process its own results.

The key holds the `repr()` of each argument, with keyword arguments sorted by name and the items of a frozenset sorted. An argument must be a value that no caller can change, as client tracking [keeps them](client-tracking.md#decoded-values): a string, number, `Decimal`, date, `UUID`, enum member or `None`, or a tuple, frozenset, named tuple, frozen dataclass or, from Python 3.15, `frozendict` of such values. Any other argument, such as a list, dict or model instance, raises `TypeError`, so pass primary keys. Arguments with the same `repr()` share a result, so a frozen dataclass with `repr=False` must not be one. A frozenset inside another argument, such as a tuple, keeps the order of its `repr()`, which can differ between processes, so each process can get its own results for it.

A result can be anything that the cache's serializer stores. A result that no caller can change, of the kinds that an argument can be, is shared: with `LocMemCache` every hit returns the stored object, and with client tracking every hit from the third read of a copy on. Any other result, such as a `dict` or a `list`, is decoded for each hit, so a caller can change the result it gets without changing the stored one. A QuerySet raises `TypeError`, since it would read its tables after the decorator checked them. Return a tuple of its rows instead.

While the function runs on a miss, the decorator records the tables of its ORM queries. If a query read a table that is not declared, read from another database, read a table that `UNCACHABLE_TABLES` or `ONLY_CACHABLE_TABLES` excludes, or ran inside `orm_cache_disabled()`, it emits `django_cachex.orm.exceptions.UndeclaredTableWarning` and does not store the result. Tables that share a key through `TABLE_KEYGEN` count as declared. Only the tables in the SQL count, so a filter such as `parent_id=...` reads the table of the filtered model alone. A decorated function called by another one reports its declared tables and the tables it read to the outer function, so the outer one declares them too. Run your tests with `-W error::django_cachex.orm.exceptions.UndeclaredTableWarning` to make them fail on the warning. These reads are not checked, so a result computed from an undeclared table through them is stored, and writes to that table do not invalidate it:

- Raw SQL, through `cursor.execute()` or `Manager.raw()`.
- Queries that the ORM cache does not cache for another reason, such as `select_for_update()`, `order_by("?")`, `Now()` or a `QUERY_KEYGEN` that raises `UncachableQuery`.

The function runs on every call, and its result is not stored, in the cases where `table_generations()` returns `None`, when `TIMEOUT` is 0 or less, and when the cache fails, which logs a warning. Inside a transaction, a write to a table that shares a key with a declared table counts as a write to a declared table, and a result is not stored when the function itself wrote a declared table, even if it rolled the write back. Threads and processes that miss at the same time each run the function. A change to `CACHEX_ORM`, `DATABASES` or `CACHES` applies from the next call.

The function must compute its result from its arguments and the declared tables only:

- The result must not depend on the request, the user, the language, the time, settings or another database. With django-tenants, the table keys do not include the schema, so pass the tenant as an argument.
- Without client tracking, each call takes one round trip to the cache server. With it, a result can be up to `max_staleness` behind a write in another process. A process sees its own writes after they return.
- Writes that the ORM cache does not see (see [Limits](#limits)) do not invalidate stored results.

`orm_cached()` raises `TypeError` for a decorated `async def` function, which you call through `sync_to_async()` instead, for no tables for a `version` that is not an int or a string, and for a name in `sets` that is not a named parameter of the function. A call raises `TypeError` for an argument that a caller can change, for a string in a parameter of `sets` and for a QuerySet result, and the first call raises `LookupError` when a declared name is neither an installed model nor a table in `ADDITIONAL_TABLES`.

### Management command

```console
python manage.py invalidate_orm_cache                    # every table
python manage.py invalidate_orm_cache shop               # an app's models, many-to-many tables included
python manage.py invalidate_orm_cache shop.Order --cache default --db default
```

## System checks

| ID | Meaning |
|----|---------|
| `cachex_orm.W001` | The cache backend cannot hold the ORM cache, so nothing is cached. |
| `cachex_orm.W002` | None of the databases are PostgreSQL or SQLite. |
| `cachex_orm.W003` | `DATABASES` is empty. |
| `cachex_orm.W004` | `CACHEX_ORM` has unknown keys. |
| `cachex_orm.W005` | A database listed in `DATABASES` has a `TEST["MIRROR"]`, so it looks like a replica. |
| `cachex_orm.E001` | `DATABASES` names an alias missing from Django's `DATABASES`. |
| `cachex_orm.E002` | `DATABASES` is neither `"supported_only"` nor a list, tuple or set. |
| `cachex_orm.E003` | `CACHE` names an alias missing from `CACHES`. |
| `cachex_orm.E004` | The cache's serializer does not bring query results back unchanged. |
| `cachex_orm.E005` | The cache could not be loaded. |
| `cachex_orm.E006` | A database listed in `DATABASES` is neither PostgreSQL nor SQLite. It is not cached. |
| `cachex_orm.E007` | A table setting is not a list, tuple or set, like `("django_session")` without its comma. The value counts as empty. |
| `cachex_orm.E008` | `WRITE_DEPENDENTS` is not a dict of lists, tuples or sets, like `{"shop_orderline": "shop_order"}`. Such a value counts as empty. |

## Limits

- The ORM cache does not see writes by other applications and database clients, rules, or `COPY`. It does not see writes by stored procedures and functions either, whether run with `callproc()` or with `CALL` or `SELECT f()` through `execute()`. SQLite's `executescript()` bypasses it too. Call `invalidate()` or `invalidate_orm_cache` after them, or list the tables that rules write in [`WRITE_DEPENDENTS`](#triggers). It finds most tables that triggers write (see [Triggers](#triggers)). Deletes follow the foreign keys that Django declares with a database-level `on_delete` (`DB_CASCADE`, `DB_SET_NULL`, `DB_SET_DEFAULT`). `TRUNCATE ... CASCADE` follows every table that references a truncated one.
- Raw SQL writes are recognized by keyword (`INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`, `ALTER`, `CREATE`, `DROP`, `REFRESH`, `REPLACE INTO`, `MERGE INTO`) and their tables by name. Tables without a model are found only when listed in `ADDITIONAL_TABLES`. Transactions opened with a raw `BEGIN` are not seen, so use `atomic()`.
- Results read from a view are cached under the view's name, so writes to the tables behind it do not invalidate them. List views in `UNCACHABLE_TABLES`, or `invalidate()` them after such writes. `REFRESH MATERIALIZED VIEW` invalidates the view it names.
- A result is keyed by the database alias, SQL and parameters. If the same SQL returns other rows depending on session state, such as django-tenants' per-tenant `search_path` or a row-level security policy reading a session setting, one tenant is served another's rows. Add that state to the query key (see [Cache keys](#cache-keys)).
- Leave replicas out of `DATABASES`. Writes to the primary do not invalidate what was cached from a replica's alias.
- Generations belong to a database alias. Two aliases of the same database, such as a pooled and a direct connection, do not invalidate each other. List only one of them in `DATABASES`.
- A failover of the cache server can lose the latest generation changes, which makes stale results current again. Run `invalidate_orm_cache` after a failover.
- Writes made while the app was uninstalled, a database was left out of `DATABASES` or `CACHE` named another alias did not invalidate the cache. Run `invalidate_orm_cache` before switching back.
- `migrate` invalidates every model of the database alias it migrates after applying a migration, and so does `flush`. After `migrate --database=direct`, run `invalidate_orm_cache --db <alias>` for a cached alias of the same database. Migrations change generations like any write, so they need the cache too, or `ENABLED` off followed by `invalidate_orm_cache`.
