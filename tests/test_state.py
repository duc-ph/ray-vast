import inspect
import re
import threading

from ray_vast.state import Candidate, ClusterState, Slot

DAY = 86400


def test_a_block_ends_after_30_days_for_a_security_failure_and_after_1_day_for_the_others():
    state = ClusterState()
    for machine_id, (kind, days) in enumerate({"security": 30, "network": 1, "timeout": 1}.items()):
        state.block(machine_id, "why", kind, now=1000.0)
        assert state.is_blocked(machine_id, now=1000.0 + days * DAY - 1), kind
        assert not state.is_blocked(machine_id, now=1000.0 + days * DAY), kind
    assert not state.is_blocked(99, now=1000.0)


def test_a_shorter_block_does_not_shorten_a_longer_one():
    """A host blocked for 30 days can still have a worker, and the end of that worker blocks the host for 1 hour."""
    state = ClusterState()
    state.block(7, "why", "security", now=1000.0)
    state.block(7, "why", "early end", now=2000.0)
    assert state.is_blocked(7, now=1000.0 + 30 * DAY - 1)


def test_slot_ids_are_not_used_again_by_a_new_provider():
    first, second = ClusterState().new_slot_id(), ClusterState().new_slot_id()
    assert re.fullmatch(r"slot-1-[0-9a-f]{6}", first)
    assert first != second  # 1 in 16 million chance of a false failure


def test_every_method_waits_for_the_state_lock():
    """The head server threads and the reconcile thread share the state: an unlocked method can lose an update (a worker that
    nobody ends, a budget that is too high)."""
    candidate = Candidate(instance_id=1, slot_id="s1", offer_id=1, machine_id=7, node_type="gpu")
    arguments = {"slot": Slot("s1", "gpu"), "slot_id": "s1", "candidate": candidate, "instance_id": 1, "ip": "192.0.2.4",
                 "machine_id": 7, "reason": "x", "kind": "network", "now": 0.0, "node_type": "gpu"}
    state = ClusterState()
    methods = [m for name, m in inspect.getmembers(state, inspect.ismethod) if not name.startswith("_")]
    assert len(methods) > 10
    callers = [threading.Thread(target=m, args=[arguments[p] for p in inspect.signature(m).parameters], name=m.__name__)
               for m in methods]
    with state.lock:  # held by this thread; RLock re-entry only works in the holder
        for caller in callers:
            caller.start()
        callers[0].join(0.2)  # an unlocked call finishes in microseconds
        assert [c.name for c in callers if not c.is_alive()] == []
    for caller in callers:
        caller.join(timeout=5)
    assert not any(c.is_alive() for c in callers)
