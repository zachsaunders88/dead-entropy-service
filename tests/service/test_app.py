import threading

from fastapi.testclient import TestClient

from dead.service.app import create_app


def test_reseeder_runs_only_inside_the_lifespan():
    before = threading.active_count()
    app = create_app()
    assert threading.active_count() == before  # building the app starts nothing
    with TestClient(app) as c:
        assert threading.active_count() > before
        r = c.get("/health")
        assert r.status_code == 200
        assert r.json()["status"] == "healthy"
        assert c.get("/entropy", params=dict(n=16)).json()["n"] == 16
    # stopped on shutdown
    for _ in range(50):
        if threading.active_count() == before:
            break
        threading.Event().wait(0.05)
    assert threading.active_count() == before


def test_each_app_gets_its_own_state():
    a, b = create_app(), create_app()
    with TestClient(a) as ca, TestClient(b) as cb:
        assert ca.get("/status").json()["secret_id"] != cb.get("/status").json()["secret_id"]


def test_a_started_dead_assumes_a_restart_unless_told_fresh(monkeypatch):
    monkeypatch.delenv("DEAD_TOKENS_FILE", raising=False)
    monkeypatch.delenv("DEAD_LEASE_FRESH", raising=False)
    with TestClient(create_app()) as c:
        r = c.post("/lane_lease", params=dict(scope="a", lanes=2))
        assert r.status_code == 409 and r.json()["reason"] == "restarting"
        # a holder from before the restart keeps its lane
        r = c.post("/lane_lease/renew", params=dict(scope="a", lane=1, lanes=2), json=dict(token="t", counter=5))
        assert r.status_code == 200 and r.json()["lane"] == 1
    monkeypatch.setenv("DEAD_LEASE_FRESH", "1")
    with TestClient(create_app()) as c:
        assert c.post("/lane_lease", params=dict(scope="a", lanes=2)).status_code == 200


def test_lease_token_is_not_in_the_url(monkeypatch):
    monkeypatch.setenv("DEAD_LEASE_FRESH", "1")
    monkeypatch.delenv("DEAD_TOKENS_FILE", raising=False)
    with TestClient(create_app()) as c:
        grant = c.post("/lane_lease", params=dict(scope="a", lanes=1)).json()
        old = dict(scope="a", lane=0, token=grant["token"], counter=1)
        assert c.post("/lane_lease/renew", params=old).status_code == 422
        r = c.post("/lane_lease/renew", params=dict(scope="a", lane=0), json=dict(token=grant["token"], counter=1))
        assert r.status_code == 200


def test_lease_table_uses_the_store_it_is_given(monkeypatch):
    from dead.service.leases import MemoryLeaseStore

    monkeypatch.setenv("DEAD_LEASE_FRESH", "1")
    monkeypatch.delenv("DEAD_TOKENS_FILE", raising=False)
    store = MemoryLeaseStore()
    with TestClient(create_app(lease_store=store)) as c:
        assert c.post("/lane_lease", params=dict(scope="a", lanes=2)).status_code == 200
    assert list(store._scopes["a"].leases) == [0]
