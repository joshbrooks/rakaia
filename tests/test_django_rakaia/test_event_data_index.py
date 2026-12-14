"""`AddEventDataIndex`: a project's migration indexes one key inside event data.

The Postgres cases are the point and need ``RAKAIA_TEST_DB=postgres``; on SQLite
the step is a no-op by design, and that is asserted on the SQLite leg. They are
``transaction=True`` because index DDL, and `CONCURRENTLY` above all, has to run
against a real connection rather than inside the transaction pytest-django lends
a plain ``django_db`` test.
"""

from __future__ import annotations

import pytest
from django.db import NotSupportedError, connection, transaction
from django.db.migrations.executor import MigrationExecutor
from django.test.utils import CaptureQueriesContext

from django_rakaia import AddEventDataIndex, DjangoStreamStore
from django_rakaia.models import StreamEvent

postgres_only = pytest.mark.skipif(
    connection.vendor != "postgresql", reason="the index is Postgres only"
)
sqlite_only = pytest.mark.skipif(
    connection.vendor != "sqlite", reason="asserts the SQLite no-op"
)

NAME = "rakaia_event_data_source"


def _run(op: AddEventDataIndex, *, forwards: bool, atomic: bool = True) -> None:
    """Apply `op` as a migration would, against the real project state."""
    state = MigrationExecutor(connection).loader.project_state()
    with connection.schema_editor(atomic=atomic) as editor:
        if forwards:
            op.database_forwards("app", editor, state, state)
        else:
            op.database_backwards("app", editor, state, state)


def _index(name: str = NAME) -> tuple[bool] | None:
    """(is valid,) for the index, or None when it does not exist."""
    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT i.indisvalid FROM pg_index i "
            "JOIN pg_class c ON c.oid = i.indexrelid WHERE c.relname = %s",
            [name],
        )
        return cursor.fetchone()


def _ddl(ctx: CaptureQueriesContext) -> list[str]:
    return [
        q["sql"]
        for q in ctx.captured_queries
        if q["sql"].lstrip().upper().startswith(("CREATE INDEX", "DROP INDEX"))
    ]


class TestTheStep:
    @pytest.mark.parametrize("key", ["a-b", "", "x" * 42, "1st", "a b", 7])
    def test_a_key_that_is_not_a_plain_name_is_refused(self, key: object) -> None:
        with pytest.raises(ValueError, match="plain key name"):
            AddEventDataIndex(key)  # type: ignore[arg-type]

    def test_it_round_trips_through_a_migration_file(self) -> None:
        op = AddEventDataIndex("source", concurrently=True)
        name, args, kwargs = op.deconstruct()
        again = AddEventDataIndex(*args, **kwargs)
        assert (name, again.key, again.concurrently) == (
            "AddEventDataIndex",
            "source",
            True,
        )
        assert AddEventDataIndex("source").deconstruct()[2] == {}

    @pytest.mark.django_db
    def test_it_leaves_the_model_state_alone(self) -> None:
        """The index is not part of rakaia's model state, or `makemigrations`
        for django_rakaia would see it go missing and write a migration."""
        state = MigrationExecutor(connection).loader.project_state()
        before = state.models["django_rakaia", "streamevent"].options.get("indexes")
        AddEventDataIndex("source").state_forwards("app", state)
        after = state.models["django_rakaia", "streamevent"].options.get("indexes")
        assert after == before


@sqlite_only
@pytest.mark.django_db(transaction=True)
def test_on_sqlite_the_concurrent_form_still_refuses_a_transaction() -> None:
    """So a migration missing `atomic = False` fails in the project's SQLite
    tests, not at its first deploy on Postgres."""
    with pytest.raises(NotSupportedError, match="atomic = False"):
        _run(AddEventDataIndex("source", concurrently=True), forwards=True)


@sqlite_only
@pytest.mark.django_db(transaction=True)
def test_on_sqlite_it_does_nothing_either_way() -> None:
    with CaptureQueriesContext(connection) as ctx:
        _run(AddEventDataIndex("source"), forwards=True)
        _run(AddEventDataIndex("source"), forwards=False)
    assert not [q for q in ctx.captured_queries if "INDEX" in q["sql"].upper()]


@postgres_only
@pytest.mark.django_db(transaction=True)
class TestOnPostgres:
    @pytest.fixture(autouse=True)
    def _no_index_left_behind(self):
        """The table is emptied between tests, but an index is DDL and stays."""
        yield
        with connection.cursor() as cursor:
            cursor.execute(f"DROP INDEX IF EXISTS {NAME}")
            cursor.execute('DROP INDEX IF EXISTS "rakaia_event_data_Source"')

    def test_forwards_builds_it_and_backwards_drops_it(self) -> None:
        op = AddEventDataIndex("source")
        _run(op, forwards=True)
        assert _index() == (True,)
        _run(op, forwards=False)
        assert _index() is None

    def test_the_orm_query_on_the_key_uses_it(self) -> None:
        """The index is only worth having if the planner can match it to what
        the ORM writes for `event__data__source__in`."""
        store = DjangoStreamStore()
        store.create("relations")
        store.append_many(
            "relations",
            [(b'{"source": "s%d", "n": %d}' % (n % 50, n), None) for n in range(500)],
        )
        _run(AddEventDataIndex("source"), forwards=True)
        # No ANALYZE by hand. This test shows the index *can* be used (seqscan is
        # off below); test_the_planner_can_use_it_straight_away guards the step's own.
        # The event table on its own: whether Postgres prefers this index to
        # walking a stream's entries depends on their sizes, but whether it *can*
        # use it depends only on the expression matching the ORM's.
        query = StreamEvent.objects.filter(data__source__in=["s1", "s2"])
        sql, params = query.query.sql_with_params()
        with transaction.atomic(), connection.cursor() as cursor:
            # A table this small would be read whole anyway; take that choice
            # away so the plan shows whether the index *can* be used.
            cursor.execute("SET LOCAL enable_seqscan = off")
            cursor.execute("EXPLAIN " + sql, params)
            plan = "\n".join(row[0] for row in cursor.fetchall())
        assert NAME in plan, plan
        assert len(list(query)) == 20

    def test_the_planner_can_use_it_straight_away(self) -> None:
        """An expression has no statistics until its table is analysed, and
        without them the planner passes the index by, so the step analyses."""
        store = DjangoStreamStore()
        store.create("relations")
        store.append_many(
            "relations", [(b'{"source": "s%d"}' % n, None) for n in range(50)]
        )
        _run(AddEventDataIndex("source"), forwards=True)
        with connection.cursor() as cursor:
            cursor.execute("SELECT count(*) FROM pg_stats WHERE tablename = %s", [NAME])
            assert cursor.fetchone() == (1,)

    def test_running_it_twice_is_harmless(self) -> None:
        _run(AddEventDataIndex("source"), forwards=True)
        _run(AddEventDataIndex("source"), forwards=True)
        assert _index() == (True,)

    def test_the_concurrent_form_refuses_a_transaction(self) -> None:
        with pytest.raises(NotSupportedError, match="atomic = False"):
            _run(AddEventDataIndex("source", concurrently=True), forwards=True)
        assert _index() is None

    def test_the_concurrent_form_builds_and_drops_without_blocking(self) -> None:
        op = AddEventDataIndex("source", concurrently=True)
        with CaptureQueriesContext(connection) as built:
            _run(op, forwards=True, atomic=False)
        assert _index() == (True,)
        with CaptureQueriesContext(connection) as dropped:
            _run(op, forwards=False, atomic=False)
        assert _index() is None
        ddl = _ddl(built) + _ddl(dropped)
        assert len(ddl) == 2
        assert all("CONCURRENTLY" in sql for sql in ddl), ddl

    def test_a_database_the_router_keeps_rakaia_off_is_left_alone(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from django.db import router

        class KeepRakaiaOff:
            def allow_migrate(self, db, app_label, **hints):  # noqa: ARG002
                return app_label != "django_rakaia"

        monkeypatch.setattr(router, "routers", [KeepRakaiaOff()])
        _run(AddEventDataIndex("source"), forwards=True)
        assert _index() is None

    def test_keys_differing_only_in_case_get_their_own_indexes(self) -> None:
        _run(AddEventDataIndex("Source"), forwards=True)
        _run(AddEventDataIndex("source"), forwards=True)
        assert _index("rakaia_event_data_Source") == (True,)
        assert _index() == (True,)

    def test_an_invalid_index_left_by_a_failed_build_is_rebuilt(self) -> None:
        """A failed `CREATE INDEX CONCURRENTLY` leaves an invalid index of the
        same name; `IF NOT EXISTS` alone would keep it, and the planner would
        never use it. Marked invalid by hand, which needs a superuser."""
        _run(AddEventDataIndex("source"), forwards=True)
        with connection.cursor() as cursor:
            cursor.execute(
                "UPDATE pg_index SET indisvalid = false WHERE indexrelid = %s::regclass",
                [NAME],
            )
        assert _index() == (False,)
        with CaptureQueriesContext(connection) as ctx:
            _run(
                AddEventDataIndex("source", concurrently=True),
                forwards=True,
                atomic=False,
            )
        assert _index() == (True,)
        # Dropped and rebuilt, both without blocking writes.
        assert [sql.split()[:3] for sql in _ddl(ctx)] == [
            ["DROP", "INDEX", "CONCURRENTLY"],
            ["CREATE", "INDEX", "CONCURRENTLY"],
        ], _ddl(ctx)
