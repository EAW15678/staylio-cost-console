"""Reporting reads the pipeline ledger read-only and never leaks connection details."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from threading import Barrier, Event, Lock
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient
import main
import reporting
from reporting import window, PURPOSE_LABELS


def test_dashboard_requests_share_a_reporting_connection_limit(monkeypatch):
    start_requests = Barrier(8)
    release_connections = Event()
    slots_occupied = Event()
    limit_exceeded = Event()
    lock = Lock()
    active_connections = 0

    @contextmanager
    def connect(*args, **kwargs):
        nonlocal active_connections
        with lock:
            active_connections += 1
            if active_connections == 4:
                slots_occupied.set()
            elif active_connections > 4:
                limit_exceeded.set()
        try:
            assert release_connections.wait(timeout=5)
            connection = Mock()
            connection.cursor.return_value = nullcontext(Mock(fetchall=Mock(return_value=[])))
            yield connection
        finally:
            with lock:
                active_connections -= 1

    def request_workflow_costs():
        repository = reporting.ReportingRepository("test-only")
        start_requests.wait(timeout=5)
        return repository.purpose_spend()

    monkeypatch.setattr(reporting.psycopg, "connect", connect)
    with ThreadPoolExecutor(max_workers=7) as executor:
        requests = [executor.submit(request_workflow_costs) for _ in range(7)]
        try:
            start_requests.wait(timeout=5)
            assert slots_occupied.wait(timeout=5)
            assert not limit_exceeded.wait(timeout=0.2)
        finally:
            release_connections.set()
        assert [request.result(timeout=5) for request in requests] == [[]] * 7

    assert active_connections == 0


def test_window_periods_are_parameterised_and_eastern():
    sql, params = window("x", "7d")
    assert sql == "x >= now() - %s::interval" and params == ["7 days"]
    sql, params = window("x", start_date="2026-10-01", end_date="2026-10-11")
    assert "America/New_York" in sql and params == ["2026-10-01", "2026-10-11"]
    assert window("x", "all") == ("TRUE", [])
    assert "date_trunc('month'" in window("x", "mtd")[0]


def test_every_run_purpose_has_a_plain_label():
    for p in ("build", "recovery", "publication", "correction", "skill_standalone", "legacy_unknown", None):
        assert PURPOSE_LABELS[p]


def test_build_cost_counts_only_linked_step_runs():
    # Recovery/publication children are reported under their own purpose, not inside a build's cost.
    assert reporting.ReportingRepository._BUILDS_SQL.count("s.run_purpose = 'skill_standalone'") == 1
    assert "k.run_purpose = 'skill_standalone'" in reporting.ReportingRepository._BUILDS_SQL


class Boom:
    def __getattr__(self, name):
        def fail(*a, **k):
            raise RuntimeError('connection to server at "1.2.3.4" failed for user "postgres"')
        return fail


class Fake:
    def builds(self, *a, **k):
        return [{"run_id": "b1", "total_cost": 2.99, "linked": True, "vendors": []}]
    def vendor_spend(self, *a, **k):
        return [{"vendor_id": "anthropic", "vendor_name": "Anthropic", "category": "ai_generation", "total_cost": 1.5, "event_count": 3}]


TEST_TOKEN = "cost-console-test-token"


def client(repo, monkeypatch):
    monkeypatch.setattr(main, "CONSOLE_API_TOKEN", TEST_TOKEN)
    monkeypatch.setitem(main.app.dependency_overrides, main.get_reporting, lambda: repo)
    return TestClient(main.app, headers={"Authorization": f"Bearer {TEST_TOKEN}"})


@pytest.mark.parametrize("configured_token", ["", "   "])
def test_missing_api_token_refuses_protected_routes(configured_token, monkeypatch):
    monkeypatch.setattr(main, "CONSOLE_API_TOKEN", configured_token)
    with TestClient(main.app) as c:
        assert c.get("/health").status_code == 200
        assert c.get("/metrics/vendors").status_code == 503
        assert c.post("/admin/bootstrap").status_code == 503


def test_configured_token_authenticates_metrics_requests(monkeypatch):
    c = client(Fake(), monkeypatch)
    assert c.get("/metrics/vendors").status_code == 200

    with TestClient(main.app) as anonymous:
        assert anonymous.get("/metrics/vendors").status_code == 401
        for token in ("wrong-token", "café"):
            response = anonymous.get(
                "/metrics/vendors",
                headers=[(b"Authorization", f"Bearer {token}".encode("latin-1"))],
            )
            assert response.status_code == 403


def test_errors_are_plain_and_never_expose_connection_details(monkeypatch):
    r = client(Boom(), monkeypatch).get("/metrics/vendors")
    assert r.status_code == 500
    assert "postgres" not in r.text and "1.2.3.4" not in r.text
    assert r.json()["detail"].startswith("Cost data unavailable")


def test_builds_and_vendors_endpoints_shape(monkeypatch):
    c = client(Fake(), monkeypatch)
    assert c.get("/metrics/builds?period=all").json()["builds"][0]["total_cost"] == 2.99
    body = c.get("/metrics/vendors?period=mtd").json()
    assert body["total"] == 1.5 and body["vendors"][0]["cost_usd"] == 1.5


def test_bad_inputs_are_rejected(monkeypatch):
    c = client(Fake(), monkeypatch)
    assert c.get("/metrics/vendors?period=forever").status_code == 422
    assert c.get("/metrics/property/not-a-uuid").status_code == 400
