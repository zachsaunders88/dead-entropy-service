import os
import subprocess
import sys
import time

import pytest
import requests
from helpers import SECRET, TOKEN

from dead.service.auth import hash_token


def _serve(port, **env):
    """Run the DEAD service under uvicorn on `port` until the test ends."""
    # each fixture is a first start, so no lease predates it
    env = dict(os.environ, PYTHONPATH=os.getcwd(), DEAD_LEASE_FRESH="1", **env)
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "--factory",
            "dead.service.app:create_app",
            "--port",
            str(port),
            "--host",
            "127.0.0.1",
        ],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    url = f"http://127.0.0.1:{port}"
    try:
        for _ in range(50):
            try:
                requests.get(f"{url}/status", timeout=0.2)
                break
            except requests.RequestException:
                time.sleep(0.1)
        yield url
    finally:
        proc.terminate()
        proc.wait(timeout=5)


@pytest.fixture
def live_dead_keys():
    yield from _serve(8013, DEAD_EPOCH_SECRET=SECRET.hex(), DEAD_EPOCH_LENGTH_S="2")


@pytest.fixture
def live_dead_leases():
    yield from _serve(8014, DEAD_LEASE_TTL_S="3", DEAD_LEASE_STALE_S="1")


@pytest.fixture
def live_dead_failing_reseeder():
    yield from _serve(8015, DEAD_TEST_KILL_RESEEDER_AFTER="3")


@pytest.fixture
def live_dead_tokens(tmp_path):
    tokens = tmp_path / "tokens"
    tokens.write_text(f"live {hash_token(TOKEN)}\n")
    yield from _serve(8016, DEAD_TOKENS_FILE=str(tokens))
