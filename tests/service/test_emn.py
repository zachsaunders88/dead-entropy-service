"""
EMN hygiene and clones: state never written out, no lost reseeds, and the instance tag
separating cloned EMNs.
"""

import logging
import random
import re
import threading
import time

from dead.service.emn import EntropyMixingNetwork
from dead.service.reseeder import Reseeder


def _cloned_emns():
    """Two EMNs as a snapshot leaves them: same state, same (cloned) kernel stream."""
    seed = bytes(range(32))
    a, b = EntropyMixingNetwork(initial_seed=seed), EntropyMixingNetwork(initial_seed=seed)
    a.prng, b.prng = random.Random(42), random.Random(42)
    return a, b


def test_identical_emn_state_and_context_gives_identical_output():
    # Clones manage the same hosts, so context=host_id does not separate them.
    a, b = _cloned_emns()
    for _ in range(20):
        assert a.next(context=b"h1") == b.next(context=b"h1")


def test_distinct_instance_tag_separates_cloned_emns():
    a, b = _cloned_emns()
    outputs = [(a.next(context=b"h1|tagA"), b.next(context=b"h1|tagB")) for _ in range(100)]
    assert all(x != y for x, y in outputs)
    assert a.get_state_bytes() != b.get_state_bytes()


def test_emn_never_writes_state_to_output(capsys, caplog):
    caplog.set_level(logging.DEBUG)
    emn = EntropyMixingNetwork()
    reseeder = Reseeder(emn)
    for _ in range(10):
        reseeder.reseed_event("test")
        emn.next(context=b"h1")
    out = capsys.readouterr()
    text = out.out + out.err + caplog.text
    assert not re.search(r"[0-9a-fA-F]{64}", text)
    assert not re.search(r"\d{70,}", text)


def test_emn_reseeds_are_not_lost_under_concurrency():
    """Every state a reseed installs must be the base of a later update."""
    emn = EntropyMixingNetwork()
    derive = emn._hkdf_derive
    mixed, salts = [], set()
    record = threading.Lock()

    def traced(ikm, salt=None, info=b"EMN"):
        new = derive(ikm, salt=salt, info=info)
        time.sleep(0)  # yield, so an unlocked read-modify-write can interleave
        with record:
            if salt is not None:
                salts.add(bytes(salt))
            if info == b"EMN-mix":
                mixed.append(new)
        return new

    emn._hkdf_derive = traced

    zero = bytes(emn.STATE_LEN)
    seen_zero = []
    stop = threading.Event()

    def draw():
        while not stop.is_set():
            emn.next(context=b"h1")
            if emn.get_state_bytes() == zero:
                seen_zero.append(1)

    reseeder = Reseeder(emn, periodic_seconds=0.001, min_interval_seconds=0.0)
    threads = [threading.Thread(target=draw) for _ in range(8)]
    for t in threads:
        t.start()
    reseeder.start_periodic()
    time.sleep(1.5)
    reseeder.stop_periodic()
    stop.set()
    for t in threads:
        t.join()
    emn.next()  # one more update after the last reseed

    assert len(mixed) > 20
    assert not seen_zero
    lost = [m for m in mixed if m not in salts]
    assert not lost, f"{len(lost)} of {len(mixed)} reseeds overwritten"
