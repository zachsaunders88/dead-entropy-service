"""
Entropy providers: jitter falls over to the OS CSPRNG, never `random`, and says so.
"""

import random

import pytest
from helpers import UNREACHABLE

from dead.client.health import DeadHealth
from dead.client.providers import DeadEntropyProvider


def test_jitter_falls_over_to_the_os_csprng_and_records_it(monkeypatch):
    health = DeadHealth()
    provider = DeadEntropyProvider(UNREACHABLE, health=health)

    def forbidden():
        raise AssertionError("stdlib random used for jitter")

    monkeypatch.setattr(random, "random", forbidden)
    for _ in range(5):
        assert 1.0 <= provider.get_jitter(1.0, 0.5) <= 1.5
    assert health.fallbacks["jitter"] == 5
    assert health.status == "degraded"
    with pytest.raises(RuntimeError):
        provider.get_jitter(1.0, 0.5, allow_fallback=False)
