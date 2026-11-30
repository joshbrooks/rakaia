"""A Django project with an access check cannot build a server that skips it.

`create_app` is the framework-free server and reads no Django settings, so in a
project that sets `RAKAIA_AUTHORIZE` it used to build a server that answered
every request unchecked: a deny-all check still let a write through with 201.
Startup now tells the server an access check is required, and building one
without it fails at once.
"""

from __future__ import annotations

import sys
from collections.abc import Callable

import pytest
from django.apps import apps

import rakaia.protocol_server as protocol_server
from django_rakaia.integration import get_asgi_app
from rakaia import ServerOptions, StreamStore, create_app


def deny_everything(_scope: object, _action: str) -> int:
    return 403


def allow_everything(_scope: object, _action: str) -> None:
    return None


@pytest.fixture
def start_django(monkeypatch: pytest.MonkeyPatch) -> Callable[[], None]:
    """Run the app's startup again, with the server's flag reset after the test."""
    monkeypatch.setattr(protocol_server, "_authorize_required", False)
    return apps.get_app_config("django_rakaia").ready


def test_create_app_refuses_to_skip_the_projects_access_check(
    settings, start_django: Callable[[], None]
) -> None:
    settings.RAKAIA_AUTHORIZE = deny_everything
    start_django()

    with pytest.raises(RuntimeError, match="get_asgi_app"):
        create_app(StreamStore())


def test_get_asgi_app_with_its_own_options_must_keep_an_access_check(
    settings, start_django: Callable[[], None]
) -> None:
    """Passing `options` replaces every setting, the access check included."""
    settings.RAKAIA_AUTHORIZE = deny_everything
    start_django()

    with pytest.raises(RuntimeError, match="RAKAIA_AUTHORIZE"):
        get_asgi_app(ServerOptions(), store=StreamStore())


def test_get_asgi_app_applies_the_setting_and_builds(
    settings, start_django: Callable[[], None]
) -> None:
    settings.RAKAIA_AUTHORIZE = deny_everything
    start_django()

    assert get_asgi_app(store=StreamStore()) is not None


def test_a_server_may_allow_everything_by_saying_so(
    settings, start_django: Callable[[], None]
) -> None:
    settings.RAKAIA_AUTHORIZE = deny_everything
    start_django()

    assert create_app(StreamStore(), ServerOptions(authorize=allow_everything))


def test_a_project_without_an_access_check_builds_as_before(
    start_django: Callable[[], None],
) -> None:
    start_django()

    assert create_app(StreamStore()) is not None


def test_a_project_without_an_access_check_loads_no_protocol_server(
    monkeypatch: pytest.MonkeyPatch, start_django: Callable[[], None]
) -> None:
    """Startup imports the server only to make the check required (ADR 0002)."""
    monkeypatch.delitem(sys.modules, "rakaia.protocol_server")
    start_django()

    assert "rakaia.protocol_server" not in sys.modules
