import logging
import random
import secrets
import threading
import time
import typing
from typing import Optional

from .emn import EntropyMixingNetwork

logger = logging.getLogger("dead.reseeder")

MAX_INTERVALS_KEPT = 10_000


class Reseeder:
    """
    Periodic reseeding of the EMN, with its own liveness.

    Output quality does not depend on the reseeder (every EMN output also takes
    fresh OS bytes), so a reseeder that stops is a governance failure, not an
    entropy failure: it must be reported, not hidden. A failing loop logs at
    CRITICAL, keeps the error, and is restarted once after a backoff; `alive`
    and `stale(now)` say whether the refresh policy is still running, and
    DEAD's /health reports both.
    """

    def __init__(
        self,
        emn: EntropyMixingNetwork,
        periodic_seconds: float | None = None,
        use_os_entropy: bool = True,
        jitter_max_seconds: float | None = None,
        jitter_frac: float | None = None,
        min_interval_seconds: float = 0.1,
        deterministic_for_tests: bool = False,
        max_restarts: int = 1,
    ):
        """
        :param emn: EMN instance
        :param period_seconds: base period for periodic reseeding (wall-clock)
        :param use_os_entropy: whether to use os.urandom when no entropy provided
        :param jitter_max_seconds: maximum additional random seconds to add (uniform [0, jitter_max_seconds])
        :param jitter_frac: alternative to jitter_max_seconds; jitter_max = period_seconds * jitter_frac
        :param min_interval_seconds: don't sleep less than this (safety)
        :param deterministic_for_tests: if True, use deterministic PRNG (not CSPRNG) for jitter - useful for unit tests
        """

        # CORE ATTRIBUTES
        self.emn = emn
        self.period_seconds = periodic_seconds
        self.jitter_max_seconds = jitter_max_seconds
        self.jitter_frac = jitter_frac
        self.min_interval_seconds = min_interval_seconds
        self._stop_event = threading.Event()
        self._thread = None
        self.use_os_entropy = use_os_entropy

        # AUDITING ATTRIBUTES
        self.reseed_count = 0
        self.last_reseed_ts: Optional[float] = None
        self.last_event: Optional[str] = None
        self.observed_intervals: typing.List[float] = []
        self.last_error = None
        self.last_error_ts = None
        self.restarts = 0
        self.max_restarts = max_restarts
        self.started_ts = None

        self._jitter_rng: Optional[random.Random]
        if deterministic_for_tests:
            import random as _rand

            self._jitter_rng = _rand.Random(0xD0D0)
            self._secure_jitter = False
        else:
            self._jitter_rng = None
            self._secure_jitter = True

    def _sample_jitter(self) -> float:
        """Return a non-negative jitter in seconds."""
        if self.jitter_max_seconds is None and self.jitter_frac is None:
            return 0.0
        if self.jitter_frac is not None:
            if self.period_seconds is None:
                raise ValueError("period_seconds must be set if jitter_frac is used")
            jitter_max = abs(self.period_seconds * float(self.jitter_frac))
        else:
            jitter_max = float(self.jitter_max_seconds)  # type: ignore[arg-type]

        if jitter_max <= 0:
            return 0.0

        # Use CS RNG if requested
        if self._secure_jitter:
            micros = int(jitter_max * 1_000_000)
            if micros <= 0:
                return 0.0
            r = secrets.randbelow(micros + 1) / 1_000_000
            return r
        else:
            return self._jitter_rng.random() * jitter_max  # type: ignore[union-attr]

    @property
    def stale_after_s(self) -> float:
        """Five worst-case periods without a reseed."""
        frac = self.jitter_frac
        if frac is None:
            frac = (self.jitter_max_seconds or 0.0) / self.period_seconds  # type: ignore[operator]
        return 5 * self.period_seconds * (1 + frac)  # type: ignore[operator]

    @property
    def alive(self) -> bool:
        return self._thread is not None and self._thread.is_alive() and not self._stop_event.is_set()

    def reseed_age(self, now: float) -> typing.Optional[float]:
        last = self.last_reseed_ts if self.last_reseed_ts is not None else self.started_ts
        return None if last is None else now - last

    def stale(self, now: float) -> bool:
        age = self.reseed_age(now)
        return age is not None and age > self.stale_after_s

    def start_periodic(self):
        if self.period_seconds is None:
            raise ValueError("period_seconds not configured")
        if self._thread is not None and self._thread.is_alive():
            return
        self.started_ts = time.time()
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._periodic_loop, daemon=True)
        self._thread.start()

    def stop_periodic(self):
        if self._thread is None:
            return
        self._stop_event.set()
        self._thread.join(timeout=2.0)
        self._thread = None

    def _periodic_loop(self):
        while True:
            try:
                self._run_periodic()
                return
            except Exception as e:
                self.last_error = repr(e)
                self.last_error_ts = time.time()
                logger.critical(
                    "Reseeder loop failed (restart %d of %d): %s", self.restarts, self.max_restarts, e, exc_info=True
                )
                if self.restarts >= self.max_restarts:
                    logger.critical("Reseeder stopped: EMN is no longer reseeded on schedule")
                    return
                self.restarts += 1
                if self._stop_event.wait(timeout=10 * float(self.period_seconds)):
                    return

    def _run_periodic(self):
        while not self._stop_event.is_set():
            loop_start = time.time()
            base = float(self.period_seconds)
            jitter = self._sample_jitter()
            sleep_time = base + jitter
            if sleep_time < self.min_interval_seconds:
                sleep_time = self.min_interval_seconds

            deadline = time.monotonic() + sleep_time
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                if self._stop_event.wait(timeout=remaining):
                    return

            slept = time.time() - loop_start
            self.observed_intervals.append(slept)
            if len(self.observed_intervals) > MAX_INTERVALS_KEPT:
                del self.observed_intervals[: -MAX_INTERVALS_KEPT // 2]
            self.reseed_event("periodic")

    def reseed_event(self, event_name: str, entropy: Optional[bytes] = None):
        """
        Trigger a reseed due to an event.
        If entropy is None and use_os_entropy==True, uses os.urandom.
        """
        if entropy is None:
            if not self.use_os_entropy:
                raise ValueError(f"reseed {event_name!r} has no entropy: none given and use_os_entropy is off")
            self.emn.reseed_from_os()
        else:
            self.emn.inject_entropy(entropy)

        # Auditing
        self.reseed_count += 1
        self.last_reseed_ts = time.time()
        self.last_event = event_name

    def close(self):
        self.stop_periodic()

        self.emn._zeroize_state()
