"""Random queries, writes and transactions: a cached read must return what the database returns.

``CACHEX_FUZZ_EXAMPLES`` sets the number of programs, for a longer local run.
"""

import os
from contextlib import nullcontext, suppress
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import pytest
from django.contrib.auth.models import Group, Permission, User
from django.core.cache import cache
from django.db import IntegrityError, connection, transaction
from django.db.models import Count, Exists, F, Max, Model, OuterRef, Q, QuerySet, Subquery
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from django_cachex.orm.api import orm_cache_disabled
from tests.orm.app.models import Test, TestChild, TestParent

if TYPE_CHECKING:
    from collections.abc import Callable

pytestmark = pytest.mark.django_db(transaction=True)

EXAMPLES = int(os.environ.get("CACHEX_FUZZ_EXAMPLES", "100"))

NAMES = st.sampled_from(["a", "b", "c"])
ROWS = st.integers(0, 3)

CONDITIONS: dict[type[Model], list[Q]] = {
    Test: [
        Q(name="a"),
        Q(owner__username="a"),
        Q(owner=None),
        Q(owner__groups__name="b"),
        Q(public=True),
        Q(owner__in=User.objects.filter(groups__name="a")),
        Q(permission__content_type__model="user"),
    ],
    User: [Q(username="a"), Q(groups__name="a"), Q(test__name="b"), Q(test=None), Q(is_staff=True)],
    Group: [Q(name="a"), Q(user=None), Q(user__username="b"), Q(user__test__public=True)],
    TestParent: [Q(name="a"), Q(testchild=None), Q(testchild__public=True)],
    TestChild: [Q(name="a"), Q(public=True), Q(permissions=None)],
}
ANNOTATIONS: dict[type[Model], list[Any]] = {
    Test: [Count("owner__groups"), Exists(Group.objects.filter(user=OuterRef("owner"))), F("owner__username")],
    User: [Count("test"), Max("groups__name"), Exists(Test.objects.filter(owner=OuterRef("pk"), public=True))],
    Group: [
        Count("user"),
        Subquery(Test.objects.filter(owner__groups=OuterRef("pk")).order_by("pk").values("name")[:1]),
    ],
    TestParent: [Exists(TestChild.objects.filter(pk=OuterRef("pk"), public=True)), F("testchild__public")],
    TestChild: [Count("permissions")],
}
RELATED: dict[type[Model], Callable[[QuerySet[Any]], Any]] = {
    Test: lambda qs: [(test, test.owner) for test in qs.select_related("owner")],
    User: lambda qs: [(user, list(user.groups.all())) for user in qs.prefetch_related("groups")],
    Group: lambda qs: [(group, list(group.user_set.all())) for group in qs.prefetch_related("user_set")],
    TestParent: list,
    TestChild: lambda qs: [(child, list(child.permissions.all())) for child in qs.prefetch_related("permissions")],
}
RESULTS: dict[str, Callable[[QuerySet[Any]], Any]] = {
    "list": list,
    "related": lambda qs: RELATED[qs.model](qs),
    "values": lambda qs: list(qs.values_list("pk", flat=True)),
    "count": lambda qs: qs.count(),
    "exists": lambda qs: qs.exists(),
    "first": lambda qs: qs.first(),
    "slice": lambda qs: list(qs[1:3]),
    "aggregate": lambda qs: qs.aggregate(Max("pk")),
    "subquery": lambda qs: list(qs.model.objects.filter(pk__in=qs.values("pk")).order_by("pk")),
}


@dataclass
class Query:
    model: type[Model]
    conditions: list[Q]
    exclude: Q | None
    annotation: Any
    result: str

    def run(self) -> Any:
        queryset = self.model._default_manager.filter(*self.conditions).order_by("pk")
        if self.exclude is not None:
            queryset = queryset.exclude(self.exclude)
        if self.annotation is not None:
            queryset = queryset.annotate(extra=self.annotation)
        return plain(RESULTS[self.result](queryset))


def plain(value: Any) -> Any:
    """``value`` with each model instance as its fields, because instances compare by primary key only."""
    if isinstance(value, Model):
        return type(value), {name: item for name, item in vars(value).items() if not name.startswith("_")}
    if isinstance(value, (list, tuple)):
        return [plain(item) for item in value]
    return value


QUERIES = st.sampled_from(list(CONDITIONS)).flatmap(
    lambda model: st.builds(
        Query,
        model=st.just(model),
        conditions=st.lists(st.sampled_from(CONDITIONS[model]), max_size=2),
        exclude=st.none() | st.sampled_from(CONDITIONS[model]),
        annotation=st.none() | st.sampled_from(ANNOTATIONS[model]),
        result=st.sampled_from(list(RESULTS)),
    ),
)


def rows(model: type[Any], row: int) -> list[Any]:
    with orm_cache_disabled():
        return list(model.objects.order_by("pk")[row : row + 1])


def raw(sql: str, params: list[Any]) -> None:
    with connection.cursor() as cursor:
        cursor.execute(sql, params)


def update_test(name: str, row: int, *, flag: bool) -> None:
    for test in rows(Test, row):
        Test.objects.filter(pk=test.pk).update(name=name, public=flag)


def save_child(name: str, row: int, *, flag: bool) -> None:
    for child in rows(TestChild, row):
        child.name, child.public = name, flag
        child.save()


def change_groups(name: str, row: int, *, flag: bool) -> None:
    groups = list(Group.objects.filter(name=name))
    for user in rows(User, row):
        if flag:
            user.groups.add(*groups)
        else:
            user.groups.remove(*groups)


WRITES: dict[str, Callable[..., Any]] = {
    "create test": lambda name, row, flag: Test.objects.create(
        name=name,
        public=flag,
        owner=next(iter(rows(User, row)), None),
    ),
    "create user": lambda name, row, flag: User.objects.create(username=name, is_staff=flag),
    "create group": lambda name, row, flag: Group.objects.create(name=name),
    "create child": lambda name, row, flag: TestChild.objects.create(name=name, public=flag),
    "bulk create": lambda name, row, flag: Test.objects.bulk_create([Test(name=name), Test(name="b", public=flag)]),
    "update test": lambda name, row, flag: update_test(name, row, flag=flag),
    "update by join": lambda name, row, flag: Test.objects.filter(owner__username=name).update(public=flag),
    "save child": lambda name, row, flag: save_child(name, row, flag=flag),
    "change groups": lambda name, row, flag: change_groups(name, row, flag=flag),
    "delete user": lambda name, row, flag: [user.delete() for user in rows(User, row)],
    "delete group": lambda name, row, flag: Group.objects.filter(name=name).delete(),
    "delete child": lambda name, row, flag: [child.delete(keep_parents=flag) for child in rows(TestChild, row)],
    "raw update": lambda name, row, flag: raw("UPDATE auth_user SET is_staff = %s WHERE username = %s", [flag, name]),
    "raw delete": lambda name, row, flag: raw("DELETE FROM ormtest_test WHERE name = %s", [name]),
}


@dataclass
class Write:
    kind: str
    name: str
    row: int
    flag: bool

    def run(self) -> None:
        with suppress(IntegrityError), transaction.atomic() if connection.in_atomic_block else nullcontext():
            WRITES[self.kind](self.name, self.row, self.flag)


@dataclass
class Atomic:
    steps: list[Any]
    rollback: bool

    def run(self) -> None:
        with transaction.atomic():
            for step in self.steps:
                execute(step)
            transaction.set_rollback(self.rollback)


def execute(step: Any) -> None:
    if not isinstance(step, Query):
        step.run()
        return
    cached = step.run()
    with orm_cache_disabled():
        assert cached == step.run()


@settings(
    max_examples=EXAMPLES,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow],
)
@given(data=st.data())
def test_cached_reads_match_the_database(data: st.DataObject):
    with orm_cache_disabled():
        for model in (Test, TestChild, TestParent, User, Group):
            model._default_manager.all().delete()
        permission = Permission.objects.filter(content_type__model="user").first()
        for name in ("a", "b"):
            user = User.objects.create(username=name)
            user.groups.add(Group.objects.create(name=name))
            Test.objects.create(name=name, owner=user, permission=permission)
            TestChild.objects.create(name=name).permissions.add(permission)
    cache.clear()

    queries = data.draw(st.lists(QUERIES, min_size=3, max_size=6))
    writes = st.builds(Write, st.sampled_from(list(WRITES)), NAMES, ROWS, st.booleans())
    steps = st.recursive(
        st.sampled_from(queries) | writes,
        lambda inner: st.builds(Atomic, st.lists(inner, min_size=2, max_size=6), st.booleans()),
        max_leaves=12,
    )
    for step in [*queries, *data.draw(st.lists(steps, min_size=1, max_size=8)), *queries]:
        execute(step)
