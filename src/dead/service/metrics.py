"""
Prometheus metrics for one DEAD app, served at /metrics.

Reseeder values are read at scrape time. DEAD's own health is evaluated on
every request, /health call and scrape; each change of status is counted in
dead_health_transitions_total and logged. Scope labels come from requests
that passed auth, so with a tokens file they are bounded by the scopes it
lists; with auth off, any client can add scopes.
"""

import logging
import threading
import time
from typing import Callable, Iterable, Optional

from prometheus_client import CollectorRegistry, Counter, Gauge, disable_created_metrics, generate_latest
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily, Metric
from prometheus_client.registry import Collector

logger = logging.getLogger("dead.server")

# no *_created series; process-wide, and the service is a process of its own
disable_created_metrics()


class _ReseederCollector(Collector):
    def __init__(self, reseeder, clock: Callable[[], float]):
        self.reseeder = reseeder
        self.clock = clock

    def collect(self) -> Iterable[Metric]:
        r = self.reseeder
        age = r.reseed_age(self.clock())
        yield GaugeMetricFamily(
            "dead_reseeder_alive", "1 while the periodic reseeder runs", value=1.0 if r.alive else 0.0
        )
        yield GaugeMetricFamily(
            "dead_reseed_age_seconds", "Seconds since the last reseed", value=float("nan") if age is None else age
        )
        yield CounterMetricFamily("dead_reseeds", "Reseeds since start", value=r.reseed_count)
        yield CounterMetricFamily(
            "dead_reseeder_restarts", "Restarts of the reseeder loop after it failed", value=r.restarts
        )


class Metrics:
    def __init__(self, reseeder, clock: Callable[[], float] = time.time):
        self.registry = CollectorRegistry()
        self.registry.register(_ReseederCollector(reseeder, clock))
        reg = self.registry
        self.key_requests = Counter("dead_key_requests", "Epoch key requests", ["scope", "endpoint"], registry=reg)
        self.lease_requests = Counter("dead_lease_requests", "Lane lease requests", ["scope", "op"], registry=reg)
        self.lease_conflicts = Counter(
            "dead_lease_conflicts", "Lane lease requests refused, by reason", ["scope", "reason"], registry=reg
        )
        self.auth_failures = Counter(
            "dead_auth_failures", "Requests refused for their bearer token", ["reason"], registry=reg
        )
        self.health_transitions = Counter(
            "dead_health_transitions", "Changes of DEAD's own health status", ["to"], registry=reg
        )
        self.healthy = Gauge("dead_healthy", "1 while DEAD's /health says healthy", registry=reg)
        self._status: Optional[str] = None
        self._lock = threading.Lock()

    def observe_health(self, status: str):
        with self._lock:
            prev, self._status = self._status, status
        self.healthy.set(1 if status == "healthy" else 0)
        if prev is not None and prev != status:
            self.health_transitions.labels(to=status).inc()
            (logger.warning if status == "healthy" else logger.critical)("DEAD health %s -> %s", prev, status)

    def render(self) -> bytes:
        return generate_latest(self.registry)
