import pytest
from fastapi.testclient import TestClient
from helpers import _wait_for
from prometheus_client.parser import text_string_to_metric_families

from dead.service.app import create_app
from dead.service.auth import hash_token


def _scrape(client, **kw):
    r = client.get("/metrics", **kw)
    assert r.status_code == 200 and r.headers["content-type"].startswith("text/plain")
    return {
        (s.name, tuple(sorted(s.labels.items()))): s.value
        for f in text_string_to_metric_families(r.text)
        for s in f.samples
    }


def test_metrics_count_keys_leases_and_conflicts(monkeypatch):
    monkeypatch.delenv("DEAD_TOKENS_FILE", raising=False)
    monkeypatch.setenv("DEAD_LEASE_FRESH", "1")
    with TestClient(create_app()) as c:
        c.get("/epoch_key", params=dict(scope="a"))
        c.get("/epoch_keys", params=dict(scope="a", start=0, end=2))
        c.get("/epoch_key", params=dict(scope="b"))
        grant = c.post("/lane_lease", params=dict(scope="a", lanes=1)).json()
        c.post("/lane_lease", params=dict(scope="a", lanes=1))  # full
        at, proof = dict(scope="a", lane=0), dict(token=grant["token"], counter=1)
        c.post("/lane_lease/renew", params=at, json=proof)
        c.post("/lane_lease/renew", params=at, json=proof)  # replayed counter: forked
        m = _scrape(c)
    assert m[("dead_key_requests_total", (("endpoint", "epoch_key"), ("scope", "a")))] == 1
    assert m[("dead_key_requests_total", (("endpoint", "epoch_keys"), ("scope", "a")))] == 1
    assert m[("dead_key_requests_total", (("endpoint", "epoch_key"), ("scope", "b")))] == 1
    assert m[("dead_lease_requests_total", (("op", "acquire"), ("scope", "a")))] == 2
    assert m[("dead_lease_requests_total", (("op", "renew"), ("scope", "a")))] == 2
    assert m[("dead_lease_conflicts_total", (("reason", "full"), ("scope", "a")))] == 1
    assert m[("dead_lease_conflicts_total", (("reason", "forked"), ("scope", "a")))] == 1
    assert m[("dead_reseeder_alive", ())] == 1 and m[("dead_healthy", ())] == 1
    assert m[("dead_reseeds_total", ())] >= 0 and m[("dead_reseed_age_seconds", ())] >= 0


def test_metrics_need_a_star_token_when_auth_is_on(tmp_path, monkeypatch):
    path = tmp_path / "tokens"
    path.write_text(f"a {hash_token('scope-a')}\n* {hash_token('ops')}\n")
    monkeypatch.setenv("DEAD_TOKENS_FILE", str(path))
    with TestClient(create_app()) as c:
        assert c.get("/metrics").status_code == 401
        assert c.get("/metrics", headers={"Authorization": "Bearer scope-a"}).status_code == 403
        c.get("/epoch_key", params=dict(scope="a"), headers={"Authorization": "Bearer nope"})
        m = _scrape(c, headers={"Authorization": "Bearer ops"})
    assert m[("dead_auth_failures_total", (("reason", "no_token"),))] == 1
    assert m[("dead_auth_failures_total", (("reason", "wrong_scope"),))] == 1
    assert m[("dead_auth_failures_total", (("reason", "bad_token"),))] == 1
    assert ("dead_key_requests_total", (("endpoint", "epoch_key"), ("scope", "a"))) not in m  # refused, not counted


def test_a_dead_reseeder_shows_as_a_health_transition(monkeypatch, caplog):
    monkeypatch.delenv("DEAD_TOKENS_FILE", raising=False)
    monkeypatch.setenv("DEAD_TEST_KILL_RESEEDER_AFTER", "3")
    with TestClient(create_app()) as c:
        assert _scrape(c)[("dead_healthy", ())] == 1
        # three reseeds, a failure, one restart after 1 s, a second failure: dead
        assert _wait_for(lambda: _scrape(c)[("dead_reseeder_alive", ())] == 0, 5.0)
        m = _scrape(c)
    assert m[("dead_healthy", ())] == 0
    assert m[("dead_health_transitions_total", (("to", "degraded"),))] == 1
    assert m[("dead_reseeder_restarts_total", ())] == 1 and m[("dead_reseeds_total", ())] == 3
    assert "DEAD health healthy -> degraded" in caplog.text


@pytest.mark.parametrize("path", ["/health", "/status"])
def test_health_and_status_stay_open(tmp_path, monkeypatch, path):
    path_ = tmp_path / "tokens"
    path_.write_text(f"* {hash_token('ops')}\n")
    monkeypatch.setenv("DEAD_TOKENS_FILE", str(path_))
    with TestClient(create_app()) as c:
        assert c.get(path).status_code == 200
