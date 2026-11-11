"""
Ways to talk to DEAD: DeadClient over HTTP, LocalDead in-process.

Both return the service's JSON bodies as dicts, raise LeaseConflict when DEAD
refuses a lease request, and raise DeadUnavailable (a RuntimeError) when DEAD
can't be reached, or DeadAuthError (a DeadUnavailable) when it refuses the
bearer token. LaneLease takes either as its transport; DeadEntropyProvider
takes either as its client.
"""

import os
import time
from typing import Callable, Optional, Tuple, Union


class DeadUnavailable(RuntimeError):
    """DEAD could not be reached, or answered with an error."""


class DeadAuthError(DeadUnavailable):
    """DEAD refused the bearer token (401) or its scope (403)."""


class LeaseConflict(Exception):
    """DEAD refused a lease request; reason is 'lost', 'forked', 'full', 'mismatch' or 'unknown_scope'."""

    def __init__(self, reason: str, message: str = ""):
        super().__init__(message or reason)
        self.reason = reason


class DeadClient:
    """
    One method per DEAD endpoint. requests is imported on first use. token is
    the scope's bearer token, by default $DEAD_TOKEN; without one, requests go
    unauthenticated, which only a DEAD with auth off accepts. For an https
    URL, verify is the CA bundle to check DEAD's certificate against (default:
    the system's) and cert this member's certificate for mTLS, a path or a
    (cert, key) pair.
    """

    def __init__(
        self,
        server_url: str = "http://127.0.0.1:8000",
        token: Optional[str] = None,
        verify: Union[bool, str, None] = None,
        cert: Union[str, Tuple[str, str], None] = None,
    ):
        self.server_url = server_url.rstrip("/")
        self.token = token if token is not None else os.environ.get("DEAD_TOKEN") or None
        self.verify = verify
        self.cert = cert
        self._session = None

    @property
    def session(self):
        if self._session is None:
            import requests

            self._session = requests.Session()
            if self.token:
                self._session.headers["Authorization"] = f"Bearer {self.token}"
            if self.verify is not None:
                self._session.verify = self.verify
            if self.cert is not None:
                self._session.cert = self.cert
        return self._session

    def close(self):
        """Close the HTTP session; the next call opens a new one."""
        if self._session is not None:
            self._session.close()
            self._session = None

    @staticmethod
    def _check_auth(resp):
        if resp.status_code in (401, 403):
            try:
                reason = resp.json().get("reason", "")
            except ValueError:
                reason = ""
            raise DeadAuthError(f"DEAD refused the bearer token ({resp.status_code} {reason})")

    def _get(self, path: str, params: dict, timeout: float, ok_statuses=(200,)) -> dict:
        try:
            resp = self.session.get(f"{self.server_url}{path}", params=params, timeout=timeout)
        except Exception as e:
            raise DeadUnavailable(str(e)) from e
        self._check_auth(resp)
        try:
            if resp.status_code not in ok_statuses:
                resp.raise_for_status()
            return resp.json()
        except Exception as e:
            raise DeadUnavailable(str(e)) from e

    def _lease_post(self, path: str, params: dict, proof: Optional[dict] = None) -> dict:
        try:
            resp = self.session.post(f"{self.server_url}{path}", params=params, json=proof, timeout=2.0)
        except Exception as e:
            raise DeadUnavailable(f"DEAD lease service unavailable: {e}") from e
        self._check_auth(resp)
        if resp.status_code == 409:
            body = resp.json()
            raise LeaseConflict(body.get("reason", "conflict"), body.get("error", ""))
        try:
            resp.raise_for_status()
            return resp.json()
        except Exception as e:
            raise DeadUnavailable(f"DEAD lease request failed: {e}") from e

    def health(self) -> dict:
        """DEAD's own health; a degraded DEAD answers 503 with the same body."""
        return self._get("/health", {}, 1.0, ok_statuses=(200, 503))

    def status(self) -> dict:
        return self._get("/status", {}, 1.0)

    def entropy(self, n: int = 32, context: Optional[str] = None) -> dict:
        params: dict = {"n": n}
        if context:
            params["context"] = context
        return self._get("/entropy", params, 1.0)

    def entropy_int(self, bits: int = 64, context: Optional[str] = None, timeout: float = 1.0) -> dict:
        params: dict = {"bits": bits}
        if context:
            params["context"] = context
        return self._get("/entropy_int", params, timeout)

    def epoch_key(self, scope: str, epoch: Optional[int] = None) -> dict:
        params: dict = {"scope": scope}
        if epoch is not None:
            params["epoch"] = epoch
        return self._get("/epoch_key", params, 1.0)

    def epoch_keys(self, scope: str, start: int, end: int) -> dict:
        # 1.5 s so one draw (keys, then entropy) fits dead.coord.params.MAX_POLL_GAP_S.
        return self._get("/epoch_keys", {"scope": scope, "start": start, "end": end}, 1.5)

    def lease_acquire(self, scope: str, lanes: int, fp: Optional[str] = None) -> dict:
        params: dict = dict(scope=scope, lanes=lanes)
        if fp is not None:
            params["fp"] = fp
        return self._lease_post("/lane_lease", params)

    def lease_renew(
        self, scope: str, lane: int, token: str, counter: int, fp: Optional[str] = None, lanes: Optional[int] = None
    ) -> dict:
        params: dict = dict(scope=scope, lane=lane)
        if fp is not None:
            params["fp"] = fp
        if lanes is not None:
            params["lanes"] = lanes
        return self._lease_post("/lane_lease/renew", params, dict(token=token, counter=counter))

    def lease_release(self, scope: str, lane: int, token: str, counter: int) -> dict:
        return self._lease_post("/lane_lease/release", dict(scope=scope, lane=lane), dict(token=token, counter=counter))


class LocalDead:
    """
    DEAD in-process, for tests and simulation: a LaneLeaseTable, an
    EpochKeyService and an EMN, any of which may be left out, on an injectable
    clock. Set reachable to False to simulate an outage.
    """

    def __init__(self, table=None, clock: Callable[[], float] = time.time, keys=None, emn=None):
        self.table = table
        self.clock = clock
        self.keys = keys
        self.emn = emn
        self.reachable = True

    def _check(self, part, name: str):
        if not self.reachable:
            raise DeadUnavailable("DEAD unavailable (simulated)")
        if part is None:
            raise DeadUnavailable(f"LocalDead has no {name}")

    def _lease(self, fn, *args, **kwargs):
        from dead.service.leases import LeaseError

        self._check(self.table, "lease table")
        try:
            return fn(*args, self.clock(), **kwargs)
        except LeaseError as e:
            raise LeaseConflict(e.reason, str(e)) from e

    def lease_acquire(self, scope, lanes, fp=None):
        return self._lease(self.table.acquire, scope, lanes, fp=fp)

    def lease_renew(self, scope, lane, token, counter, fp=None, lanes=None):
        return self._lease(self.table.renew, scope, lane, token, counter, fp=fp, lanes=lanes)

    def lease_release(self, scope, lane, token, counter):
        return self._lease(self.table.release, scope, lane, token, counter)

    def epoch_key(self, scope: str, epoch: Optional[int] = None) -> dict:
        self._check(self.keys, "epoch key service")
        return self.keys.key(scope, epoch, self.clock())

    def epoch_keys(self, scope: str, start: int, end: int) -> dict:
        self._check(self.keys, "epoch key service")
        return self.keys.keys_body(scope, start, end, self.clock())

    def entropy_int(self, bits: int = 64, context: Optional[str] = None, timeout: float = 1.0) -> dict:
        self._check(self.emn, "EMN")
        ctx = context.encode() if context else None
        raw = b""
        while len(raw) < (bits + 7) // 8:
            raw += self.emn.next(context=ctx)
        value = int.from_bytes(raw[: (bits + 7) // 8], "big") & ((1 << bits) - 1)
        return {"value": str(value), "bits": bits}
