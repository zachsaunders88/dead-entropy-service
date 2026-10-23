"""
DEAD's lease table: distinct lanes, clone detection by counter replay, lapsed lanes held back.
"""

import pytest

from dead.service.leases import LaneLeaseTable, LeaseError


def test_lease_table_hands_out_distinct_lanes_until_full():
    table = LaneLeaseTable(ttl_s=90, stale_s=10)
    lanes = {table.acquire("s", 3, 0.0)["lane"] for _ in range(3)}
    assert lanes == {0, 1, 2}
    with pytest.raises(LeaseError) as e:
        table.acquire("s", 3, 1.0)
    assert e.value.reason == "full"
    with pytest.raises(ValueError):
        table.acquire("s", 4, 1.0)  # lane count is fixed per scope


def test_counter_replay_revokes_the_lease_for_both_holders():
    table = LaneLeaseTable(ttl_s=90, stale_s=10)
    grant = table.acquire("s", 2, 0.0)
    lane, token = grant["lane"], grant["token"]
    table.renew("s", lane, token, 1, 30.0)  # original
    with pytest.raises(LeaseError) as e:
        table.renew("s", lane, token, 1, 31.0)  # clone, same counter
    assert e.value.reason == "forked"
    with pytest.raises(LeaseError) as e:
        table.renew("s", lane, token, 2, 60.0)  # original's next renewal
    assert e.value.reason == "lost"
    # The forked lane is offered last, and only as safe once both copies'
    # leases would have lapsed.
    first = table.acquire("s", 2, 61.0)
    second = table.acquire("s", 2, 61.0)
    assert first["lane"] != lane and second["lane"] == lane
    assert second["usable_from"] == 31.0 + 90 + 10


def test_counter_gaps_from_lost_responses_are_accepted():
    table = LaneLeaseTable(ttl_s=90, stale_s=10)
    grant = table.acquire("s", 1, 0.0)
    table.renew("s", 0, grant["token"], 3, 30.0)  # attempts 1 and 2 never arrived
    table.renew("s", 0, grant["token"], 4, 60.0)


def test_lapsed_lane_is_held_back_and_clean_release_is_not():
    table = LaneLeaseTable(ttl_s=90, stale_s=10)
    a = table.acquire("s", 2, 0.0)
    b = table.acquire("s", 2, 0.0)
    table.release("s", b["lane"], b["token"], 1, 5.0)
    again = table.acquire("s", 2, 6.0)
    assert again["lane"] == b["lane"] and again["usable_from"] == 6.0
    table.release("s", again["lane"], again["token"], 1, 7.0)
    # a lapses at 90 (crash); its lane is safe only from 100.
    late = [table.acquire("s", 2, 95.0) for _ in range(2)]
    by_lane = {g["lane"]: g["usable_from"] for g in late}
    assert by_lane[a["lane"]] == 100.0
