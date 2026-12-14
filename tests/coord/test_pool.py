"""
CoordinatedPool. The central property v1.1 lacks: members never draw the same item,
whatever their local state and whenever they draw, provided the quarantine covers the
longest gap between two draws of a holder.
"""

import heapq
import random
from collections import Counter

import pytest
from helpers import SCOPE, SECRET, _KeyProvider

from dead.client.providers import SecretsProvider, StandardRandomProvider
from dead.coord.params import CoordinationParams
from dead.coord.pool import CoordinatedPool, Holder
from dead.service.epochs import HMACKeySchedule


def _items(n):
    return [f"job-{i:03}" for i in range(n)]


def _members(k, n=254, reuse_window_s=2, epoch_length_s=1.0, quarantine_s=1.5, swaps_per_epoch=None):
    schedule = HMACKeySchedule(SECRET)
    pools = []
    for r in range(k):
        pool = CoordinatedPool(
            _items(n), reuse_window_s, provider=_KeyProvider(schedule, seed=r), member_id=str(r), scope=SCOPE
        )
        pool.configure(CoordinationParams(k, epoch_length_s, quarantine_s, swaps_per_epoch=swaps_per_epoch))
        pools.append(pool)
    return pools


def _holder(r, j=0):
    return Holder(f"m{r}w{j}", 1)


def test_pool_items_are_distinct_strings():
    assert CoordinatedPool([3, 10, 2]).items == ["3", "10", "2"]
    with pytest.raises(ValueError):
        CoordinatedPool([])
    with pytest.raises(ValueError):
        CoordinatedPool(["a", "b", "a"])


def test_draws_are_disjoint_under_adversarial_local_state():
    rng = random.Random(7)
    for trial in range(60):
        k = rng.randint(2, 7)
        pools = _members(k, reuse_window_s=1_000)
        now = 10_000.0 + trial * 3.7
        items = pools[0].items
        draws = []
        for r, pool in enumerate(pools):
            holder = _holder(r)
            excluded = rng.sample(items, rng.randint(0, len(items) // 2))
            pool.released[holder.id] = [(a, now) for a in excluded]
            try:
                draws.append(pool.draw(holder, now))
            except RuntimeError:
                pass
        assert len(draws) == len(set(draws)), (trial, draws)


def test_quarantined_items_are_never_drawn():
    pool = _members(5, quarantine_s=1.5, swaps_per_epoch=20)[0]
    holders = [_holder(0, j) for j in range(3)]
    for step in range(400):
        now = 2_000.0 + step * 0.37
        lane, quarantined = pool.lane_candidates(now)
        assert quarantined, "expected transfers at this drift rate"
        item = pool.draw(holders[step % 3], now)
        assert item in lane and item not in quarantined


def test_failed_draw_keeps_the_current_item():
    # DEAD becomes unreachable when a new epoch's key is needed: the draw
    # must fail loudly and leave the holder where it was.
    pool = _members(3)[0]
    holder = _holder(0)
    pool.draw(holder, 50.0)
    held = holder.item

    def unavailable(scope, start, end):
        raise RuntimeError("DEAD epoch keys unavailable")

    pool.provider.get_epoch_keys = unavailable  # type: ignore[attr-defined]
    with pytest.raises(RuntimeError):
        pool.draw(holder, 50.0 + 120.0)
    assert holder.item == held
    assert pool.in_use[held] == holder.id
    assert pool.released.get(holder.id, []) == []


def test_reuse_window_is_relaxed_before_any_hard_constraint():
    pool = _members(3, n=6, reuse_window_s=100, quarantine_s=0.0)[0]
    holder = _holder(0)
    for step in range(5):
        pool.draw(holder, 50.0 + step * 0.01)
    assert pool.relaxations > 0
    assert pool.in_use[holder.item] == holder.id


def test_configure_rejects_unsafe_settings():
    provider = _KeyProvider(HMACKeySchedule(SECRET), 0)
    params = CoordinationParams(5, 30, 33)

    def pool(member_id="0", scope=SCOPE, prov=provider):
        return CoordinatedPool(_items(254), provider=prov, member_id=member_id, scope=scope)

    with pytest.raises(ValueError):
        pool("5").configure(params)
    with pytest.raises(ValueError):
        pool("a").configure(params)
    with pytest.raises(ValueError):
        pool(scope=None).configure(params)
    with pytest.raises(ValueError):
        pool(prov=StandardRandomProvider()).configure(params)
    with pytest.raises(ValueError):
        pool().configure(CoordinationParams(5, 30, quarantine_s=30 * 65))
    with pytest.raises(ValueError):
        pool().configure(CoordinationParams(5, 30, 33, window_epochs=1000))
    with pytest.raises(ValueError):
        pool().configure(CoordinationParams(5, 30, 33, swaps_per_epoch=1))  # 120 swaps don't mix 254 items
    leased = pool(member_id=None)
    leased.configure(params, leased=True)
    assert leased.lane_index is None


def test_uncoordinated_pool_keeps_holders_apart_and_respects_reuse():
    pool = CoordinatedPool(_items(8), reuse_window_s=10, provider=StandardRandomProvider())
    holders = [_holder(0, j) for j in range(3)]
    for h in holders:
        pool.place(h)
    for step in range(50):
        now = 1_000.0 + step
        h = holders[step % 3]
        pool.draw(h, now)
        assert len({x.item for x in holders}) == 3
        assert h.item not in [i for i, t in pool.released[h.id] if now - t < 10]


def test_uncoordinated_pool_refuses_when_nothing_is_eligible():
    pool = CoordinatedPool(_items(2), reuse_window_s=10)
    a, b = _holder(0, 0), _holder(0, 1)
    pool.draw(a, 0.0)
    pool.draw(b, 0.0)
    held = a.item
    with pytest.raises(RuntimeError):
        pool.draw(a, 1.0)  # the only free item is the one a just released
    assert a.item == held and pool.in_use[held] == a.id  # a failed draw keeps the current item
    assert pool.released.get(a.id, []) == []


def test_withdraw_releases_the_item_into_the_reuse_history():
    pool = _members(3)[0]
    holder = _holder(0)
    item = pool.draw(holder, 50.0)
    pool.withdraw(holder, 51.0)
    assert holder.item is None and item not in pool.in_use
    assert pool.released[holder.id] == [(item, 51.0)]
    pool.withdraw(holder, 52.0)  # nothing held, nothing happens
    assert pool.released[holder.id] == [(item, 51.0)]


def test_safe_until_needs_no_dead_call():
    pool = _members(3, epoch_length_s=1.0, quarantine_s=1.5)[0]
    holder = _holder(0)
    assert pool.safe_until(holder) == float("inf")  # holds nothing
    pool.draw(holder, 50.2)
    deadline = pool.safe_until(holder)
    assert deadline == pytest.approx(51 + 1.5)  # can leave the lane at epoch 51 at the earliest

    def unavailable(scope, start, end):
        raise RuntimeError("DEAD epoch keys unavailable")

    pool.provider.get_epoch_keys = unavailable  # type: ignore[attr-defined]
    assert pool.safe_until(holder) == deadline


def test_withdrawal_deadline_allows_for_clock_skew():
    # Old owner's clock runs skew behind true time, the new owner's skew ahead.
    # The old owner has to be off the item (true time) before the new owner can
    # admit it (true time). Without the 2 * skew term they overlap by 2 * skew.
    skew, L, Q = 0.5, 1.0, 3.0
    schedule = HMACKeySchedule(SECRET)

    def member(r, s):
        pool = CoordinatedPool(_items(254), 2, provider=_KeyProvider(schedule, seed=r), member_id=str(r), scope=SCOPE)
        pool.configure(CoordinationParams(2, L, Q, swaps_per_epoch=20, max_skew_s=s))
        return pool

    def overlap(s):
        old, new, holder = member(0, s), member(1, s), _holder(0)
        for e in range(1000, 3000):
            item = old.draw(holder, e * L + 0.3)
            if old.lanes.lane_of(e + 1)[item] == 1:
                break
        else:
            pytest.fail("no item left lane 0")
        withdrawn_true = old.safe_until(holder) + skew
        admit_local = (e + 1) * L + Q
        lane, quarantined = new.lane_candidates(admit_local)
        assert item in lane and item not in quarantined
        _, quarantined = new.lane_candidates(admit_local - 0.01)
        assert item in quarantined
        return withdrawn_true - (admit_local - skew)

    assert overlap(skew) <= 0
    assert overlap(0.0) == pytest.approx(2 * skew)
    with pytest.raises(ValueError):
        member(0, -0.1)


def test_lane_change_needs_every_holder_withdrawn():
    pool = CoordinatedPool(_items(60), provider=_KeyProvider(HMACKeySchedule(SECRET), 0), scope=SCOPE)
    pool.configure(CoordinationParams(4, 1.0, 1.5), leased=True)
    holder = _holder(0)
    with pytest.raises(RuntimeError, match="No lane leased"):
        pool.draw(holder, 10.0)
    pool.set_lane(2)
    pool.draw(holder, 10.0)
    with pytest.raises(RuntimeError, match="Withdraw"):
        pool.set_lane(1)
    pool.withdraw(holder, 11.0)
    pool.set_lane(1, usable_from=20.0)
    with pytest.raises(RuntimeError, match="unusable"):
        pool.draw(holder, 15.0)
    with pytest.raises(ValueError):
        pool.set_lane(4)


def _async_fleet_duplicates(k, m, T, n, intervals, seed):
    """
    Asynchronous fleet as in s2_local_state_divergence.run_async: each holder
    draws at t + I + U[0, I/2], one epoch per interval, persistent local
    state. Returns the number of events after which an item was held twice.
    """
    pools = _members(k, n=n, reuse_window_s=T, quarantine_s=1.5)
    holders = [[_holder(r, j) for j in range(m)] for r in range(k)]
    rng = random.Random(seed)
    queue = []
    for r in range(k):
        for j in range(m):
            pools[r].draw(holders[r][j], 100.0)
            heapq.heappush(queue, (100.0 + rng.uniform(0, 1), r, j))
    duplicates = 0
    while queue[0][0] < 100.0 + intervals:
        t, r, j = heapq.heappop(queue)
        pools[r].draw(holders[r][j], t)
        held = Counter(h.item for row in holders for h in row)
        duplicates += any(c > 1 for c in held.values())
        heapq.heappush(queue, (t + 1 + rng.uniform(0, 0.5), r, j))
    return duplicates


# seeds fixed: the v2 import seeded these from hash(cidr), which changes per process
@pytest.mark.parametrize("n,m,T,seed", [(30, 1, 2, 1), (254, 2, 2, 2), (254, 1, 10, 3)])
def test_asynchronous_fleet_never_collides(n, m, T, seed):
    assert _async_fleet_duplicates(5, m, T, n, intervals=300, seed=seed) == 0


def test_default_provider_is_the_os_csprng():
    assert isinstance(CoordinatedPool(_items(4)).provider, SecretsProvider)
