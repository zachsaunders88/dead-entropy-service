import threading

from fastapi.testclient import TestClient

from dead.service.app import create_app


def test_reseeder_runs_only_inside_the_lifespan():
    before = threading.active_count()
    app = create_app()
    assert threading.active_count() == before      # building the app starts nothing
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
