"""The lease table on a store that behaves like an external one: copies in and out, compare-and-set, retries."""

import copy
import random
from unittest.mock import ANY

import pytest

from dead.service.leases import LaneLeaseTable, LeaseError, MemoryLeaseStore, ScopeState


class CasStore:
    """State only as copies, written back if the version is unchanged. The first try of every update conflicts."""

    def __init__(self):
        self.data = {}  # scope -> (version, state)
        self.tries = 0

    def update(self, scope, fn):
        conflict = True
        while True:
            version, stored = self.data.get(scope, (0, None))
            self.tries += 1
            state, result = fn(copy.deepcopy(stored))
            if conflict:
                # another DEAD wrote in between: same state, new version
                self.data[scope] = (version + 1, stored)
                conflict = False
                continue
            if self.data.get(scope, (0, None))[0] == version:
                if state is not None:
                    self.data[scope] = (version + 1, copy.deepcopy(state))
                return result


def _sequence(store):
    """The golden lease sequence: two grants, a mismatch, renewals, a replayed counter, a release."""
    tokens = random.Random("store-tokens")
    table = LaneLeaseTable(ttl_s=3.0, stale_s=1.0, token_source=lambda: tokens.randbytes(16).hex(), store=store)
    log = []

    def call(fn, *args, **kw):
        try:
            log.append(fn(*args, **kw))
        except LeaseError as e:
            log.append(dict(error=e.reason))

    call(table.acquire, "s", 3, 0.0, fp="fp1")
    call(table.acquire, "s", 3, 0.1, fp="fp1")
    call(table.acquire, "s", 3, 0.2, fp="other")
    a, b = log[0], log[1]
    call(table.renew, "s", a["lane"], a["token"], 1, 1.0, fp="fp1")
    call(table.renew, "s", a["lane"], a["token"], 1, 1.1, fp="fp1")  # replayed counter
    call(table.renew, "s", a["lane"], a["token"], 2, 1.2, fp="fp1")  # revoked by the fork
    call(table.release, "s", b["lane"], b["token"], 1, 2.5)
    call(table.acquire, "s", 3, 2.6, fp="fp1")
    call(table.renew, "nowhere", 0, "x", 1, 3.0)
    log.append(table.snapshot("s", 8.0))
    return log


def _untokened(log):
    # a retried acquire draws a new token, which the contract allows
    return [{k: v for k, v in entry.items() if k != "token"} for entry in log]


def test_retrying_copying_store_gives_the_same_answers_as_memory():
    cas = CasStore()
    expected = _sequence(MemoryLeaseStore())
    assert _untokened(_sequence(cas)) == _untokened(expected)
    assert [e.get("error") for e in expected if "error" in e] == ["mismatch", "forked", "lost", "unknown_scope"]
    assert cas.tries > len(expected)  # every update retried at least once


def test_a_refusal_that_changes_state_is_stored():
    cas = CasStore()
    table = LaneLeaseTable(ttl_s=90, stale_s=10, store=cas)
    grant = table.acquire("s", 1, 0.0)
    table.renew("s", 0, grant["token"], 1, 1.0)
    with pytest.raises(LeaseError, match="snapshot clone"):
        table.renew("s", 0, grant["token"], 1, 2.0)
    _, state = cas.data["s"]
    assert isinstance(state, ScopeState)
    assert state.leases == {} and state.safe_from[0] == 2.0 + 90 + 10
    # the next acquire sees the revoke: the lane waits out ttl + stale
    assert table.acquire("s", 1, 3.0)["usable_from"] == 102.0


def test_unknown_scope_creates_nothing_and_bad_lanes_store_nothing():
    cas = CasStore()
    table = LaneLeaseTable(store=cas)
    with pytest.raises(LeaseError):
        table.snapshot("s", 0.0)
    with pytest.raises(ValueError):
        table.acquire("s", 0, 0.0)
    assert cas.data.get("s", (0, None))[1] is None


def test_restart_readoption_on_a_retrying_store():
    cas = CasStore()
    table = LaneLeaseTable(ttl_s=90, stale_s=10, store=cas, fresh=False, started_at=0.0)
    table.renew("s", 1, "t-old", 5, 10.0, lanes=2)
    _, state = cas.data["s"]
    assert state.adopted == {1} and state.leases[1].counter == 5
    with pytest.raises(LeaseError, match="not held"):
        table.renew("s", 1, "t-other", 1, 11.0, lanes=2)  # once per lane, retries included
    assert table.acquire("s", 2, 95.0) == dict(
        scope="s", lane=0, token=ANY, counter=0, now=95.0, expires_at=185.0, ttl_s=90, usable_from=100.0
    )
