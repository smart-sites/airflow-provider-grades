import os
import tempfile
from types import SimpleNamespace

import pytest

os.environ.setdefault("AIRFLOW_HOME", tempfile.mkdtemp(prefix="airflow-home-"))
os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
os.environ.setdefault("AIRFLOW__CORE__UNIT_TEST_MODE", "True")

from grades_provider.hooks.grades import GradesHook  # noqa: E402

COMPANY = "4b2551e3-0000-4000-8000-000000000001"
REVIEW = "4b2551e3-0000-4000-8000-0000000000aa"
BASE = "https://app.grades.com/api/v1"


@pytest.fixture
def api_key(monkeypatch):
    """Every hook gets a connection whose Password field is a fake test key."""
    state = {"password": "gk_test_abc123"}

    def fake_get_connection(cls, conn_id):
        return SimpleNamespace(conn_id=conn_id, password=state["password"])

    monkeypatch.setattr(GradesHook, "get_connection", classmethod(fake_get_connection))
    return state
