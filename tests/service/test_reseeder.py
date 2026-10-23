"""
Reseeder liveness: a dead reseeder is reported, and it logs rather than prints.
"""

import logging
import time

import pytest
from helpers import _wait_for

from dead.service.emn import EntropyMixingNetwork
from dead.service.reseeder import Reseeder


def _failing_reseeder(fail_from, period=0.01):
    reseeder = Reseeder(EntropyMixingNetwork(), periodic_seconds=period, jitter_frac=0.2, min_interval_seconds=0.0)
    real = reseeder.reseed_event

    def reseed(event_name, entropy=None):
        if reseeder.reseed_count >= fail_from:
            raise RuntimeError("injected reseed failure")
        real(event_name, entropy)

    reseeder.reseed_event = reseed
    return reseeder


def test_reseed_without_any_entropy_is_refused():
    reseeder = Reseeder(EntropyMixingNetwork(), use_os_entropy=False)
    with pytest.raises(ValueError, match="no entropy"):
        reseeder.reseed_event("manual")
    assert reseeder.reseed_count == 0
    reseeder.reseed_event("manual", b"\x01" * 32)
    assert reseeder.reseed_count == 1


def test_reseeder_death_is_reported():
    from dead.service.app import dead_health

    reseeder = _failing_reseeder(fail_from=4)
    reseeder.start_periodic()
    try:
        assert _wait_for(lambda: reseeder.reseed_count == 4, 2.0)
        last = reseeder.last_reseed_ts
        # Stale within its bound, while the single restart is still pending.
        seen = _wait_for(lambda: dead_health(reseeder, None, time.time())["status"] == "degraded", 2.0)
        assert seen is not None
        assert time.time() - last <= reseeder.stale_after_s + 0.05
        assert "reseed_stale" in dead_health(reseeder, None, time.time())["reasons"]
        # The restart fails too, and the thread ends.
        assert _wait_for(lambda: not reseeder.alive, 2.0)
        health = dead_health(reseeder, None, time.time())
        assert health["reasons"] == ["reseeder_dead", "reseed_stale"]
        assert health["reseeder_restarts"] == 1 and "injected" in health["last_error"]
    finally:
        reseeder.stop_periodic()


def test_reseeder_logs_not_prints(capsys, caplog):
    caplog.set_level(logging.CRITICAL, logger="dead.reseeder")
    reseeder = _failing_reseeder(fail_from=0)
    reseeder.max_restarts = 0
    reseeder.start_periodic()
    assert _wait_for(lambda: not reseeder.alive, 2.0)
    out = capsys.readouterr()
    assert out.out == "" and out.err == ""
    assert any(r.levelno == logging.CRITICAL and "Reseeder" in r.getMessage() for r in caplog.records)
