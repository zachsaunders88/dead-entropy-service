"""
DEAD HTTP service.

/health is 200 'healthy' or 503 'degraded' with reasons (reseeder_dead,
reseed_stale); an ephemeral epoch secret or auth being off is a warning,
not a 503. Every
/entropy, /entropy_int, /epoch_key and /epoch_keys response also carries
`dead_health`, so a member learns DEAD is degraded on its next call
without polling /health. Degraded DEAD keeps serving: outputs take fresh OS
bytes on every call, so a stopped reseeder is a governance failure to signal,
not an entropy failure to refuse service over.

Endpoints that serve keys, leases or entropy need a bearer token when
DEAD_TOKENS_FILE is set (auth.py). /metrics serves Prometheus metrics
(metrics.py), to a '*' token when auth is on.

DEAD_TEST_KILL_RESEEDER_AFTER=n (tests only) makes every reseed after the
n-th raise, to exercise the reseeder failure path end to end.
"""

import base64
import logging
import os
import secrets
import time
from contextlib import asynccontextmanager
from threading import Lock
from typing import Optional

from fastapi import FastAPI, Header
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST
from pydantic import BaseModel

from .auth import ANY_SCOPE, Tokens
from .emn import EntropyMixingNetwork
from .epochs import EpochKeyService, HashChainKeySchedule, HMACKeySchedule, KeySchedule
from .leases import LaneLeaseTable, LeaseError, LeaseStore
from .metrics import Metrics
from .reseeder import Reseeder

logger = logging.getLogger("dead.server")


class LeaseProof(BaseModel):
    """A lease's token and counter. Sent in the body, so the token stays out of URLs and access logs."""

    token: str
    counter: int


def dead_health(reseeder, epoch_service, now: float, auth_on: bool = True) -> dict:
    """DEAD's own governance health: is the refresh policy still running?"""
    reasons, warnings = [], []
    if not reseeder.alive:
        reasons.append("reseeder_dead")
    if reseeder.stale(now):
        reasons.append("reseed_stale")
    if epoch_service is not None and epoch_service.secret_source == "ephemeral":
        warnings.append("secret_ephemeral")
    if not auth_on:
        warnings.append("auth_off")
    return dict(
        status="degraded" if reasons else "healthy",
        reasons=reasons,
        warnings=warnings,
        reseed_age_s=reseeder.reseed_age(now),
        reseeder_restarts=reseeder.restarts,
        last_error=reseeder.last_error,
    )


def _build_epoch_service() -> EpochKeyService:
    """
    Epoch-key configuration (DEAD v2.0), read from the environment so that
    several instances can be started with identical settings:

      DEAD_EPOCH_SECRET     hex, >= 16 bytes. Instances sharing it serve the same
                            keys. If unset, a random secret is drawn, which is
                            correct for a single instance only.
      DEAD_EPOCH_SCHEDULE   'hmac' (default) or 'chain'. See epoch.py: the chain
                            hides no more than hmac, and every v2.0 result was
                            produced with hmac keys.
      DEAD_EPOCH_LENGTH_S   epoch length in seconds (default 30, as in v1.1).
    """
    secret_hex = os.environ.get("DEAD_EPOCH_SECRET")
    if secret_hex:
        secret = bytes.fromhex(secret_hex)
        source = "configured"
    else:
        secret = secrets.token_bytes(32)
        source = "ephemeral"
        logger.warning("DEAD_EPOCH_SECRET unset: epoch keys are local to this instance")
    schedule_name = os.environ.get("DEAD_EPOCH_SCHEDULE", "hmac")
    schedule: KeySchedule
    if schedule_name == "chain":
        schedule = HashChainKeySchedule(secret)
    elif schedule_name == "hmac":
        schedule = HMACKeySchedule(secret)
    else:
        raise ValueError(f"Unknown DEAD_EPOCH_SCHEDULE {schedule_name!r}")
    length = float(os.environ.get("DEAD_EPOCH_LENGTH_S", "30"))
    return EpochKeyService(schedule, epoch_length_s=length, secret_source=source)


def create_app(lease_store: Optional[LeaseStore] = None) -> FastAPI:
    """
    Build the service. Nothing runs until startup, the reseeder starts in the lifespan.
    lease_store holds the lease table (leases.LeaseStore); the default keeps it in this
    process. To use another, run the app yourself, e.g. uvicorn.run(create_app(store)).
    """
    emn = EntropyMixingNetwork()

    def _emn_bytes(n: int, context: Optional[str] = None) -> bytes:
        """Generate n bytes from EMN by concatenating 32-byte blocks from next()."""
        chunks = []
        remaining = n
        ctx_bytes = context.encode("utf-8") if context else None

        while remaining > 0:
            block = emn.next(context=ctx_bytes)  # returns 32 bytes
            if len(block) == 0:
                raise RuntimeError("EMN.next() returned empty block")
            take = min(len(block), remaining)
            chunks.append(block[:take])
            remaining -= take
        return b"".join(chunks)

    # The EMN locks its own state; this only keeps a multi-block response contiguous.
    lock = Lock()

    reseeder = Reseeder(
        emn,
        periodic_seconds=0.10,  # 100 ms
        jitter_frac=0.20,
        deterministic_for_tests=False,
    )
    if os.environ.get("DEAD_TEST_KILL_RESEEDER_AFTER"):
        _kill_after = int(os.environ["DEAD_TEST_KILL_RESEEDER_AFTER"])
        _real_reseed = reseeder.reseed_event

        def _failing_reseed(event_name, entropy=None):
            if reseeder.reseed_count >= _kill_after:
                raise RuntimeError("reseed failure injected by DEAD_TEST_KILL_RESEEDER_AFTER")
            _real_reseed(event_name, entropy)

        reseeder.reseed_event = _failing_reseed  # type: ignore[method-assign]

    epoch_service = _build_epoch_service()
    tokens_file = os.environ.get("DEAD_TOKENS_FILE")
    tokens = Tokens.load(tokens_file) if tokens_file else None
    if tokens is None:
        logger.warning("DEAD_TOKENS_FILE unset: keys, leases and entropy are served without authentication")

    # Lane leases (DEAD v2.0). DEAD_LEASE_TTL_S is how long a lease lasts without
    # renewal; DEAD_LEASE_STALE_S is how long a lapsed member's holders may still be
    # using their items (for addresses: DNS TTL, open flows) plus the member's
    # reaction time. This table is per-instance: run one lease authority per scope.
    # DEAD_LEASE_FRESH=1 says no member holds a lease yet (first start only);
    # otherwise a restart is assumed and lanes wait out the old leases (leases.py).
    lease_table = LaneLeaseTable(
        ttl_s=float(os.environ.get("DEAD_LEASE_TTL_S", "90")),
        stale_s=float(os.environ.get("DEAD_LEASE_STALE_S", "10")),
        fresh=os.environ.get("DEAD_LEASE_FRESH", "0") == "1",
        started_at=time.time(),
        store=lease_store,
    )

    metrics = Metrics(reseeder)
    start_ts = time.time()

    @asynccontextmanager
    async def lifespan(app):
        nonlocal start_ts
        start_ts = time.time()
        reseeder.start_periodic()
        yield
        reseeder.stop_periodic()

    app = FastAPI(title="DEAD Entropy Service", lifespan=lifespan)

    def _health() -> dict:
        body = dead_health(reseeder, epoch_service, time.time(), auth_on=tokens is not None)
        metrics.observe_health(body["status"])
        return body

    def _health_status() -> str:
        return _health()["status"]

    def _denied(authorization: Optional[str], scope: Optional[str]) -> Optional[JSONResponse]:
        if tokens is None:
            return None
        refused = tokens.check(authorization, scope)
        if refused is None:
            return None
        code, reason = refused
        metrics.auth_failures.labels(reason=reason).inc()
        message = "token not valid for this scope" if code == 403 else "a valid bearer token is required"
        headers = {"WWW-Authenticate": "Bearer"} if code == 401 else None
        return JSONResponse({"error": message, "reason": reason}, status_code=code, headers=headers)

    @app.get("/health")
    def health():
        body = _health()
        return JSONResponse(body, status_code=200 if body["status"] == "healthy" else 503)

    @app.get("/status")
    def status():
        """Reseed counters. Kept for compatibility; /health is the liveness check."""
        now = time.time()
        return {
            "status": "ok",
            "uptime_s": now - start_ts,
            "reseed_count": getattr(reseeder, "reseed_count", None),
            "last_reseed_ts": getattr(reseeder, "last_reseed_ts", None),
            "reseeder_alive": reseeder.alive,
            "reseed_age_s": reseeder.reseed_age(now),
            "secret_id": epoch_service.secret_id,
            "secret_source": epoch_service.secret_source,
        }

    @app.get("/metrics")
    def get_metrics(authorization: Optional[str] = Header(None)):
        if denied := _denied(authorization, ANY_SCOPE):
            return denied
        _health()  # a scrape sees a transition even if nothing else called
        return Response(metrics.render(), media_type=CONTENT_TYPE_LATEST)

    @app.get("/entropy")
    def get_entropy(n: int = 32, context: Optional[str] = None, authorization: Optional[str] = Header(None)):
        """Return n bytes of entropy, base64 encoded."""
        if denied := _denied(authorization, None):
            return denied
        if n <= 0:
            return JSONResponse({"error": "n must be positive"}, status_code=400)

        with lock:
            try:
                raw = _emn_bytes(n, context=context)
            except Exception as e:
                return JSONResponse({"error": str(e)}, status_code=500)

        encoded = base64.b64encode(raw).decode()
        return JSONResponse({"data": encoded, "n": n, "dead_health": _health_status()})

    @app.get("/entropy_int")
    def get_entropy_int(bits: int = 64, context: Optional[str] = None, authorization: Optional[str] = Header(None)):
        """Return an integer with the requested number of random bits."""
        if denied := _denied(authorization, None):
            return denied
        if bits <= 0:
            return JSONResponse({"error": "bits must be positive"}, status_code=400)

        nbytes = (bits + 7) // 8
        with lock:
            try:
                raw = _emn_bytes(nbytes, context=context)
            except Exception as e:
                return JSONResponse({"error": str(e)}, status_code=500)

        val = int.from_bytes(raw, "big") & ((1 << bits) - 1)
        return JSONResponse({"value": str(val), "bits": bits, "dead_health": _health_status()})

    @app.get("/epoch_key")
    def get_epoch_key(scope: str = "global", epoch: Optional[int] = None, authorization: Optional[str] = Header(None)):
        """
        Key for a clock-aligned epoch (the current one if `epoch` is omitted).
        Every instance with the same secret returns the same key for the same
        (scope, epoch). Epochs that have not started are refused.
        """
        if denied := _denied(authorization, scope):
            return denied
        metrics.key_requests.labels(scope=scope, endpoint="epoch_key").inc()
        try:
            return JSONResponse(dict(epoch_service.key(scope, epoch, time.time()), dead_health=_health_status()))
        except ValueError as e:
            return JSONResponse({"error": str(e)}, status_code=400)

    @app.get("/epoch_keys")
    def get_epoch_keys(scope: str, start: int, end: int, authorization: Optional[str] = Header(None)):
        """Keys for epochs start..end inclusive, for partition replay."""
        if denied := _denied(authorization, scope):
            return denied
        metrics.key_requests.labels(scope=scope, endpoint="epoch_keys").inc()
        try:
            return JSONResponse(
                dict(epoch_service.keys_body(scope, start, end, time.time()), dead_health=_health_status())
            )
        except ValueError as e:
            return JSONResponse({"error": str(e)}, status_code=400)

    def _lease_call(authorization, fn, scope, *args, **kwargs):
        if denied := _denied(authorization, scope):
            return denied
        metrics.lease_requests.labels(scope=scope, op=fn.__name__).inc()
        try:
            return JSONResponse(fn(scope, *args, time.time(), **kwargs))
        except LeaseError as e:
            metrics.lease_conflicts.labels(scope=scope, reason=e.reason).inc()
            return JSONResponse({"error": str(e), "reason": e.reason}, status_code=409)
        except ValueError as e:
            return JSONResponse({"error": str(e)}, status_code=400)

    @app.post("/lane_lease")
    def lane_lease_acquire(
        scope: str, lanes: int, fp: Optional[str] = None, authorization: Optional[str] = Header(None)
    ):
        """
        Lease any free lane of `scope`; the response says when it is safe to use.
        `fp` is the replica's coordination fingerprint; one that differs from the
        current holders' is refused (reason 'mismatch').
        """
        return _lease_call(authorization, lease_table.acquire, scope, lanes, fp=fp)

    @app.post("/lane_lease/renew")
    def lane_lease_renew(
        proof: LeaseProof,
        scope: str,
        lane: int,
        fp: Optional[str] = None,
        lanes: Optional[int] = None,
        authorization: Optional[str] = Header(None),
    ):
        """Extend a lease. A counter not above the last one seen revokes it (clone)."""
        return _lease_call(
            authorization, lease_table.renew, scope, lane, proof.token, proof.counter, fp=fp, lanes=lanes
        )

    @app.post("/lane_lease/release")
    def lane_lease_release(proof: LeaseProof, scope: str, lane: int, authorization: Optional[str] = Header(None)):
        """Give a lane back after withdrawing every holder in it."""
        return _lease_call(authorization, lease_table.release, scope, lane, proof.token, proof.counter)

    return app


def serve_forever(
    host="127.0.0.1",
    port=8000,
    ssl_certfile: Optional[str] = None,
    ssl_keyfile: Optional[str] = None,
    ssl_ca_certs: Optional[str] = None,
):
    """Entry point that runs the DEAD service. A CA bundle turns on mTLS: clients need a certificate it signed."""
    import ssl

    import uvicorn

    if ssl_ca_certs and not ssl_certfile:
        raise ValueError("mTLS needs the server's own certificate too (ssl_certfile)")
    uvicorn.run(
        "dead.service.app:create_app",
        factory=True,
        host=host,
        port=port,
        reload=False,
        workers=1,
        # an idle TLS keep-alive connection otherwise holds shutdown for asyncio's 30 s SSL timeout
        timeout_graceful_shutdown=5,
        ssl_certfile=ssl_certfile,
        ssl_keyfile=ssl_keyfile,
        ssl_ca_certs=ssl_ca_certs,
        ssl_cert_reqs=ssl.CERT_REQUIRED if ssl_ca_certs else ssl.CERT_NONE,
    )
