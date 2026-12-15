"""Migration steps rakaia offers to the projects that use it.

`AddEventDataIndex` puts an index on one key inside every event's data, from a
migration in the project's own app::

    from django.db import migrations
    from django_rakaia import AddEventDataIndex

    class Migration(migrations.Migration):
        dependencies = [("django_rakaia", "0014_generation")]
        operations = [AddEventDataIndex("source")]
"""

from __future__ import annotations

import re
from typing import Any

from django.db import NotSupportedError, models
from django.db.migrations.operations.base import Operation
from django.db.models.fields.json import KeyTransform

__all__ = ["AddEventDataIndex"]

# The key is part of an index name (63 bytes on Postgres) and of the indexed
# expression, so it is held to a plain name rather than quoted.
_KEY = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,40}$")


class AddEventDataIndex(Operation):
    """Index ``data -> key`` on rakaia's event table, from the project's migration.

    A query that filters on that key through the ORM, such as
    ``StreamEntry.objects.filter(event__data__source__in=[...])``, then reads a
    few index pages instead of every event. The index is built from Django's own
    rendering of the key lookup, so it is the expression the ORM writes and the
    planner can use it. It is named ``rakaia_event_data_<key>``, and reversing the
    migration drops it. After building, it analyses the event table: until then
    Postgres has no statistics on the expression and the planner may pass the index by.

    The values under the key must be small: Postgres refuses an index entry over
    about 2.7 kB, and then refuses the append that would write one, on any stream.

    Postgres only. On SQLite the ORM wraps the lookup in a `JSON_TYPE` test and
    has the database bind the path, so no expression index matches it, and the
    step does nothing there, both ways. It still refuses ``concurrently=True``
    inside a transaction there, so a migration that forgot ``atomic = False``
    fails in a project's SQLite tests rather than at deploy.

    ``concurrently=True`` builds and drops without blocking writes to the event
    table, for a large one. Postgres cannot do that inside a transaction, so the
    migration must say ``atomic = False``; the step refuses to run otherwise.

    The index name keeps the key's case, so ``"Source"`` and ``"source"`` are two
    indexes. A migration that uses the step names ``django_rakaia.operations`` in a
    squashed file, so that module path is kept.

    It does not change Django's model state, which belongs to rakaia's own
    migrations; it is to the event table what `RunSQL` is to any other.
    """

    reversible = True
    reduces_to_sql = True

    def __init__(self, key: str, *, concurrently: bool = False) -> None:
        if not isinstance(key, str) or not _KEY.match(key):
            raise ValueError(
                "AddEventDataIndex needs a plain key name (letters, digits, "
                f"underscore, at most 41 characters), got {key!r}"
            )
        self.key = key
        self.concurrently = concurrently

    @property
    def index_name(self) -> str:
        return f"rakaia_event_data_{self.key}"

    def deconstruct(self) -> tuple[str, list[Any], dict[str, Any]]:
        kwargs: dict[str, Any] = {}
        if self.concurrently:
            kwargs["concurrently"] = True
        return self.__class__.__qualname__, [self.key], kwargs

    def describe(self) -> str:
        return f"Index event data key {self.key!r}" + (
            " concurrently" if self.concurrently else ""
        )

    @property
    def migration_name_fragment(self) -> str:
        return f"rakaia_event_data_{self.key}"

    def state_forwards(self, app_label: str, state: Any) -> None:
        pass

    def _event_model(self, state: Any) -> Any:
        return state.apps.get_model("django_rakaia", "StreamEvent")

    def _applies(self, schema_editor: Any, model: Any) -> bool:
        # Refused on every database, so a migration missing `atomic = False`
        # fails in a project's SQLite tests rather than at deploy on Postgres.
        if self.concurrently and schema_editor.connection.in_atomic_block:
            raise NotSupportedError(
                "AddEventDataIndex(concurrently=True) cannot run inside a "
                "transaction (set atomic = False on the migration)."
            )
        if schema_editor.connection.vendor != "postgresql":
            return False
        return bool(self.allow_migrate_model(schema_editor.connection.alias, model))

    def _is_invalid(self, schema_editor: Any) -> bool:
        with schema_editor.connection.cursor() as cursor:
            cursor.execute(
                "SELECT NOT i.indisvalid FROM pg_index i "
                "JOIN pg_class c ON c.oid = i.indexrelid WHERE c.relname = %s",
                [self.index_name],
            )
            row = cursor.fetchone()
        return bool(row and row[0])

    def database_forwards(
        self,
        app_label: str,  # noqa: ARG002 - Django's signature
        schema_editor: Any,
        from_state: Any,  # noqa: ARG002
        to_state: Any,
    ) -> None:
        model = self._event_model(to_state)
        if not self._applies(schema_editor, model):
            return
        index = models.Index(KeyTransform(self.key, "data"), name=self.index_name)
        sql = str(index.create_sql(model, schema_editor))
        quoted = schema_editor.quote_name(self.index_name)
        plain = f"CREATE INDEX {quoted}"
        if not sql.startswith(plain):
            raise RuntimeError(f"unexpected index SQL: {sql}")
        # A concurrent build that failed leaves an invalid index the planner
        # never uses, and IF NOT EXISTS would keep it; drop it so a retry builds.
        if self._is_invalid(schema_editor):
            schema_editor.execute(
                "DROP INDEX "
                + ("CONCURRENTLY " if self.concurrently else "")
                + f"IF EXISTS {quoted}"
            )
        # IF NOT EXISTS, so a second app asking for the same key does not fail.
        schema_editor.execute(
            "CREATE INDEX "
            + ("CONCURRENTLY " if self.concurrently else "")
            + f"IF NOT EXISTS {quoted}"
            + sql[len(plain) :]
        )
        # Postgres keeps no statistics on an expression until the table is next
        # analysed, and until then the planner may pass the index by: on a Partisipa
        # restore a save's lookup walked every entry (29-45 ms) with it built, and
        # used it (1.6 ms) once analysed.
        schema_editor.execute(
            f"ANALYZE {schema_editor.quote_name(model._meta.db_table)}"
        )

    def database_backwards(
        self,
        app_label: str,  # noqa: ARG002 - Django's signature
        schema_editor: Any,
        from_state: Any,
        to_state: Any,  # noqa: ARG002
    ) -> None:
        model = self._event_model(from_state)
        if not self._applies(schema_editor, model):
            return
        schema_editor.execute(
            "DROP INDEX "
            + ("CONCURRENTLY " if self.concurrently else "")
            + f"IF EXISTS {schema_editor.quote_name(self.index_name)}"
        )
