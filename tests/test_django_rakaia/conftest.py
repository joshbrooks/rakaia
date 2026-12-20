"""Fixtures for every Django test."""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from asgiref.sync import SyncToAsync
from django.db import connections


@pytest.fixture(scope="session")
def django_db_setup(django_db_setup) -> Iterator[None]:  # noqa: ARG001
    """pytest-django's own, closing one more connection before it drops the databases.

    An async test's database calls run on one thread that asgiref keeps for the
    life of the process, so pytest-django, which closes only this thread's
    connections, leaves that one open and Postgres refuses the drop.
    """
    yield
    SyncToAsync.single_thread_executor.submit(connections.close_all).result()
