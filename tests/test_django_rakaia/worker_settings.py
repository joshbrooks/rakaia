"""Settings for the worker processes `test_wake_real_worker.py` starts: the suite's
own, on the database the running test uses, with a queue kept in it."""

import os

from .settings import *  # noqa: F403
from .settings import DATABASES

DATABASES["default"]["NAME"] = os.environ["RAKAIA_WORKER_DB"]
TASKS = {"default": {"BACKEND": "django_tasks_db.DatabaseBackend"}}
