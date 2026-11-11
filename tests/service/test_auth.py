import pytest
from fastapi.testclient import TestClient

from dead.cli import main
from dead.service.app import create_app
from dead.service.auth import Tokens, hash_token

AUDIT, OTHER, ADMIN = "audit-token", "other-token", "admin-token"


@pytest.fixture
def tokens_file(tmp_path, monkeypatch):
    path = tmp_path / "tokens"
    lines = ["# scope token-hash", f"audit {hash_token(AUDIT)}", "", f"other {hash_token(OTHER)}  # a comment"]
    path.write_text("\n".join(lines + [f"* {hash_token(ADMIN)}", ""]))
    monkeypatch.setenv("DEAD_TOKENS_FILE", str(path))
    return path


def _bearer(token):
    return {"Authorization": f"Bearer {token}"}


def test_auth_is_off_without_a_tokens_file(monkeypatch):
    monkeypatch.delenv("DEAD_TOKENS_FILE", raising=False)
    with TestClient(create_app()) as c:
        assert "auth_off" in c.get("/health").json()["warnings"]
        assert c.get("/health").status_code == 200  # a warning, not a 503
        assert c.get("/epoch_key", params=dict(scope="audit")).status_code == 200


def test_scope_endpoints_need_that_scopes_token(tokens_file):
    with TestClient(create_app()) as c:
        assert "auth_off" not in c.get("/health").json()["warnings"]
        assert c.get("/status").status_code == 200  # open
        key = dict(scope="audit")
        r = c.get("/epoch_key", params=key)
        assert r.status_code == 401 and r.json()["reason"] == "no_token"
        assert r.headers["WWW-Authenticate"] == "Bearer"
        assert c.get("/epoch_key", params=key, headers=_bearer("nope")).json()["reason"] == "bad_token"
        r = c.get("/epoch_key", params=key, headers=_bearer(OTHER))
        assert r.status_code == 403 and r.json()["reason"] == "wrong_scope"
        assert c.get("/epoch_key", params=key, headers=_bearer(AUDIT)).status_code == 200
        assert c.get("/epoch_key", params=key, headers=_bearer(ADMIN)).status_code == 200
        # the default scope is a scope like any other
        assert c.get("/epoch_key", headers=_bearer(AUDIT)).status_code == 403
        r = c.get("/epoch_keys", params=dict(scope="audit", start=0, end=1), headers=_bearer(OTHER))
        assert r.status_code == 403


def test_leases_need_the_scope_token_and_entropy_any_token(tokens_file, monkeypatch):
    monkeypatch.setenv("DEAD_LEASE_FRESH", "1")
    with TestClient(create_app()) as c:
        lease = dict(scope="audit", lanes=2)
        assert c.post("/lane_lease", params=lease).status_code == 401
        assert c.post("/lane_lease", params=lease, headers=_bearer(OTHER)).status_code == 403
        grant = c.post("/lane_lease", params=lease, headers=_bearer(AUDIT)).json()
        at = dict(scope="audit", lane=grant["lane"])
        proof = dict(token=grant["token"], counter=1)
        # a lease token is not a bearer token
        assert c.post("/lane_lease/renew", params=at, json=proof, headers=_bearer(OTHER)).status_code == 403
        assert c.post("/lane_lease/renew", params=at, json=proof, headers=_bearer(AUDIT)).status_code == 200
        proof["counter"] = 2
        assert c.post("/lane_lease/release", params=at, json=proof).status_code == 401
        assert c.post("/lane_lease/release", params=at, json=proof, headers=_bearer(AUDIT)).json()["released"]
        assert c.get("/entropy", params=dict(n=8)).status_code == 401
        assert c.get("/entropy_int", headers=_bearer("nope")).status_code == 401
        assert c.get("/entropy", params=dict(n=8), headers=_bearer(OTHER)).status_code == 200
        assert c.get("/entropy_int", headers=_bearer(AUDIT)).status_code == 200


def test_tokens_file_is_checked_at_startup(tmp_path, monkeypatch):
    bad = tmp_path / "tokens"
    for text in ("audit\n", "audit not-a-hash\n", f"audit {'g' * 64}\n", "# nothing\n"):
        bad.write_text(text)
        with pytest.raises(ValueError):
            Tokens.load(str(bad))
    monkeypatch.setenv("DEAD_TOKENS_FILE", str(bad))
    with pytest.raises(ValueError):
        create_app()


def test_dead_token_prints_a_token_and_its_hash(capsys, tmp_path):
    assert main(["token", "audit"]) == 0
    token_line, file_line = capsys.readouterr().out.splitlines()
    token = token_line.split()[1]
    assert file_line.split()[1:] == ["audit", hash_token(token)]
    path = tmp_path / "tokens"
    path.write_text(" ".join(file_line.split()[1:]) + "\n")
    assert Tokens.load(str(path)).check(f"Bearer {token}", "audit") is None
    assert token not in path.read_text()
    assert main(["token", "two words"]) == 1
    assert main(["token", "a#b"]) == 1
