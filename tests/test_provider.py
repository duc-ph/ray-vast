import logging
import re
import socket
import threading
import time
from datetime import datetime, timedelta, timezone

import botocore.exceptions
import pytest
import requests
from ray.autoscaler.node_launch_exception import NodeLaunchException
from ray.autoscaler.tags import TAG_RAY_NODE_KIND, TAG_RAY_NODE_STATUS, TAG_RAY_USER_NODE_TYPE

import ray_vast.provider
from fakes.provider_env import offer
from fakes.worker_world import reserve_ports
from ray_vast import pki
from ray_vast.vast_api import VastError

LABEL = "ray-vast:c1"
NODE_CONFIG = {"offer_query": {"gpu_ram": {"gte": 24000}}, "disk_gb": 40}
TAGS = {TAG_RAY_NODE_KIND: "worker", TAG_RAY_USER_NODE_TYPE: "gpu", TAG_RAY_NODE_STATUS: "uninitialized"}
RESOURCES = {"CPU": 4, "GPU": 1}


def create(provider, count=1, node_type="gpu"):
    return list(provider.create_node_with_resources_and_labels(NODE_CONFIG, {**TAGS, TAG_RAY_USER_NODE_TYPE: node_type}, count,
                                                               RESOURCES, {}))


def instance_ids(env):
    return sorted(env.vast.instances)


def rented_offers(env):
    return [r["offer_id"] for r in env.vast.requests]


def worker_nodes(provider):
    return provider.non_terminated_nodes({TAG_RAY_NODE_KIND: "worker"})


def enroll(provider, instance_id, slot_id=None):
    """What the head server does on a good /enroll: mark enrolled and fill a slot."""
    with provider.state.lock:
        cand = provider.state.candidates[instance_id]
        slot = provider.state.slots[slot_id or cand.slot_id]
        provider.state.mark_enrolled(instance_id)
        slot.instance_id, slot.status = instance_id, "setting-up"


@pytest.fixture
def one(env):
    """A provider with one candidate (instance 101 on machine 11) that no pass has seen running yet."""
    env.vast.offers = [offer(1, 11)]
    p = env.make(candidate_factor=1)
    [p.slot] = create(p)
    return p


# ---- what Ray sees ----

def test_head_is_always_listed_with_the_tags_v2_needs(env):
    p = env.make()
    p.terminate_node("head")  # ignored
    assert p.non_terminated_nodes({}) == ["head"] and worker_nodes(p) == []
    assert p.node_tags("head") == {TAG_RAY_NODE_KIND: "head", TAG_RAY_USER_NODE_TYPE: "head",
                                   TAG_RAY_NODE_STATUS: "up-to-date"}
    assert p.is_running("head") and not p.is_terminated("head") and p.external_ip("head") == "198.51.100.9"


def test_the_read_methods_answer_from_memory(env, one):
    before = len(env.vast.calls)
    assert one.non_terminated_nodes({TAG_RAY_USER_NODE_TYPE: "gpu"}) == [one.slot]
    assert not one.is_running(one.slot) and not one.is_terminated(one.slot) and one.internal_ip(one.slot) is None
    one.set_node_tags(one.slot, {"x": "y"})
    assert one.node_tags(one.slot) == {**TAGS, "x": "y"}
    assert one.node_tags("slot-gone") == {} and not one.is_running("slot-gone") and one.is_terminated("slot-gone")
    assert len(env.vast.calls) == before


# ---- create ----

def test_create_rents_candidates_and_returns_slots_without_waiting(env, caplog):
    caplog.set_level(logging.DEBUG)
    env.vast.offers = [offer(1, 11, direct_port_count=20), offer(2, 12, direct_port_count=249), offer(3, 13)]
    p = env.make()
    assert create(p) == worker_nodes(p) and len(worker_nodes(p)) == 1
    assert env.vast.last_query["num_gpus"] == {"eq": 1} and env.vast.last_query["direct_port_count"] == {"gte": 14}  # 10 + CPU 4
    first, second = env.vast.requests  # candidate_factor 2 x count 1
    assert env.vast.last_query["allocated_storage"] == 40  # without it, the prices of the offers (the budget) are for about 8 GB
    assert first["label"] == LABEL and first["disk_gb"] == 40 and first["image"] == "img:1" and first["image_login"] is None
    assert first["args"][:2] == ["sh", "-c"] and "bootstrap" in first["args"][2]
    assert first["env"]["RAYVAST_HEAD_IP"] == "198.51.100.9" and first["env"]["RAYVAST_CLUSTER"] == "c1"
    assert (first["env"]["RAYVAST_PORT_A"], first["env"]["RAYVAST_PORT_B"]) == ("7443", "7444")
    assert first["env"]["RAYVAST_CA_SHA256"] == pki.ca_fingerprint(p.head_server.ca_cert_pem)
    assert first["env"]["RAYVAST_BOOTSTRAP_SHA256"] == p.head_server.bootstrap_sha256
    assert (first["identity_ports"], second["identity_ports"]) == (20, 64)  # what the offer has, at most 64
    # Each candidate gets its own join token, and no log shows it.
    tokens = [r["env"]["RAYVAST_JOIN_TOKEN"] for r in env.vast.requests]
    assert tokens[0] != tokens[1] and all(re.fullmatch("[0-9a-f]{64}", t) for t in tokens)
    assert [p.state.candidates[i].join_token for i in (101, 102)] == tokens
    assert not any(t in repr(p.state.candidates) for t in tokens)
    p.terminate_node(worker_nodes(p)[0])
    assert "ending instance 101" in caplog.text and not any(t in caplog.text for t in tokens)


def test_a_create_that_rents_nothing_raises_and_leaves_no_slot_and_no_reservation(env):
    p = env.make(max_dollars_per_hour=0.5, candidate_factor=1)
    with pytest.raises(NodeLaunchException) as e:
        create(p)
    assert e.value.category == "no offers"
    env.vast.offers = [offer(1, 11, dph=0.5)]
    env.vast.fail_create = True
    with pytest.raises(NodeLaunchException):
        create(p)
    assert p.non_terminated_nodes({}) == ["head"]
    env.vast.fail_create = False
    assert len(create(p)) == 1  # the failed rental gave its part of the budget back


def test_budget_limits_rentals(env):
    env.vast.offers = [offer(1, 11, dph=4), offer(2, 12, dph=6), offer(3, 13, dph=5)]
    p = env.make(max_dollars_per_hour=9, candidate_factor=3)
    create(p)
    assert rented_offers(env) == [1, 3]  # exactly 9 dollars per hour
    with pytest.raises(NodeLaunchException) as e:
        create(p)
    assert e.value.category == "budget"


def test_create_in_the_gap_between_reservation_and_rental_cannot_pass_the_budget(env):
    env.vast.offers = [offer(1, 11, dph=1), offer(2, 12, dph=1)]
    p = env.make(max_dollars_per_hour=1.5, candidate_factor=1)
    errors = []

    def second_create_runs_while_the_first_is_renting():
        # The first create has taken its offer and has not recorded the rental yet.
        def second():
            try:
                create(p)
            except NodeLaunchException as e:
                errors.append(e)

        t = threading.Thread(target=second)
        t.start()
        t.join(timeout=10)

    env.vast.on_create = second_create_runs_while_the_first_is_renting
    create(p)
    assert len(env.vast.instances) == 1 and p.state.total_dph() == 1
    assert [e.category for e in errors] == ["budget"]


def test_one_create_call_rents_at_most_one_candidate_on_each_offer_ip(env):
    # On a host without hairpin NAT, the head refuses all but one of them, and each refused slot counts for the breaker.
    env.vast.offers = [offer(1, 11, public_ipaddr="198.51.100.55"), offer(2, 12, public_ipaddr="198.51.100.55"),
                       offer(3, 13), offer(4, 14), offer(5, 15, public_ipaddr="198.51.100.56")]
    create(env.make(), count=2)
    assert rented_offers(env) == [1, 3, 4, 5]  # offers without an IP are not limited


def test_an_offer_on_a_no_hairpin_ip_is_rented_only_while_no_worker_is_on_it(env, caplog):
    # The head refuses a second worker there; without the skip, the cheapest-first loop would rent the same host again.
    caplog.set_level(logging.INFO)
    ip = "198.51.100.55"
    env.vast.offers = [offer(1, 11, public_ipaddr=ip)]
    p = env.make(candidate_factor=1)
    p.state.no_hairpin_ips.add(ip)
    create(p)
    env.vast.run(101, ip)
    p.reconcile_once()
    enroll(p, 101)
    env.vast.offers = [offer(2, 12, public_ipaddr=ip), offer(3, 13, public_ipaddr=ip)]
    with pytest.raises(NodeLaunchException):
        create(p)
    assert rented_offers(env) == [1]
    # "no rentable offer" alone does not show why; one line does.
    assert [ip in r.getMessage() for r in caplog.records if "no hairpin NAT" in r.getMessage()] == [True]


def test_reconcile_passes_during_a_create_call_keep_the_instances_that_are_not_recorded_yet(env, monkeypatch):
    env.vast.offers = [offer(1, 11), offer(2, 12)]
    p = env.make(candidate_factor=2)
    rent = env.vast.create_instance

    def rent_then_reconcile(*args, **kwargs):
        instance_id = rent(*args, **kwargs)
        p.reconcile_once()  # vast lists the instance, and the provider does not know its ID yet
        return instance_id

    monkeypatch.setattr(env.vast, "create_instance", rent_then_reconcile)
    create(p)
    p.reconcile_once()  # a slot dropped during the call would end its instances in this pass
    assert "destroy_instance" not in env.vast.calls
    assert instance_ids(env) == [101, 102] and set(p.state.candidates) == {101, 102}


# ---- a private image ----

def test_each_rental_sends_the_image_login_from_the_secrets_dir(env, tmp_path, caplog):
    caplog.set_level("DEBUG")
    (tmp_path / "secrets" / "image_login").write_text("-u me -p hush-token ghcr.io\n")
    env.vast.offers = [offer(1, 11), offer(2, 22)]
    p = env.make(image_login_env="DOCKER_LOGIN")
    create(p)
    assert [r["image_login"] for r in env.vast.requests] == ["-u me -p hush-token ghcr.io"] * 2
    env.vast.instances[101].update(actual_status="exited", status_msg="Error: login -u me -p hush-token ghcr.io: denied")
    p.reconcile_once()
    assert "instance status 'exited': <hidden" in caplog.text
    assert "hush" not in caplog.text + repr(p) + repr(p.provider_config) + repr(p.state.blocklist)


@pytest.mark.parametrize("content, error", [(None, FileNotFoundError), ("-p hush-token", ValueError)])
def test_a_missing_or_bad_image_login_file_stops_the_provider_at_start(env, tmp_path, content, error):
    if content is not None:
        (tmp_path / "secrets" / "image_login").write_text(content)
    with pytest.raises(error, match="image.login") as e:
        env.make(image_login_env="DOCKER_LOGIN")
    assert "hush" not in str(e.value) and env.vast.calls == []


# ---- the reconcile pass: candidates ----

def test_running_candidate_gets_ip_and_sg_rule(env, one):
    one.reconcile_once()
    assert env.rules() == []
    env.vast.run(101, "198.51.100.55")
    one.reconcile_once()
    assert env.rules() == ["198.51.100.55/32"] and one.state.ip_refs == {"198.51.100.55": 1}
    env.vast.instances[101]["public_ipaddr"] = "203.0.113.66"  # an IP change before enrollment ends it too
    one.reconcile_once()
    assert instance_ids(env) == [] and env.rules() == []


@pytest.mark.parametrize("error", [
    botocore.exceptions.ClientError({"Error": {"Code": "RulesPerSecurityGroupLimitExceeded", "Message": "x"}}, "op"),
    botocore.exceptions.ClientError({"Error": {"Code": "RequestLimitExceeded", "Message": "x"}}, "op"),
    botocore.exceptions.ReadTimeoutError(endpoint_url="https://ec2.us-west-2.amazonaws.com"),
], ids=["group full", "AWS refuses", "AWS timeout"])
def test_a_candidate_without_a_rule_is_ended_with_no_block_and_the_others_stay(env, monkeypatch, error):
    env.vast.offers = [offer(1, 11), offer(2, 12)]
    p = env.make(candidate_factor=1)
    create(p), create(p)
    env.vast.run(102, "198.51.100.56")
    p.reconcile_once()  # healthy; now AWS fails for the next rule
    enroll(p, 102)

    def fail(**kwargs):
        raise error
    monkeypatch.setattr(env.ec2, "authorize_security_group_ingress", fail)
    env.vast.run(101, "198.51.100.55")
    p.reconcile_once()
    assert instance_ids(env) == [102] and p.state.ip_refs == {"198.51.100.56": 1}
    assert not p.state.is_blocked(11, env.clock())  # the fault is on the AWS side, not on the host


@pytest.mark.parametrize("image_size_gb, limit", [(10, 300), (50, 800), (100, 900), (None, 900)])
def test_a_candidate_that_does_not_run_within_the_pull_limit_is_ended_and_its_host_blocked(env, image_size_gb, limit):
    # 2 x the image size / inet_down, clamped to 5-15 min: 50 GB x 8000 Mb / 1000 Mb/s x 2 = 800 s.
    env.vast.offers = [offer(1, 11, inet_down=1000)]
    p = env.make(candidate_factor=1, image_size_gb=image_size_gb)
    create(p)
    env.clock.now += limit
    p.reconcile_once()
    assert instance_ids(env) == [101]
    env.clock.now += 1
    p.reconcile_once()
    assert instance_ids(env) == [] and p.state.is_blocked(11, env.clock())
    assert worker_nodes(p) == []  # slot removed: v2 asks again


def test_the_enrollment_limit_of_1_minute_starts_when_the_candidate_runs_with_an_ip(env, one):
    env.vast.instances[101]["actual_status"] = "running"  # no public_ipaddr yet
    one.reconcile_once()
    env.clock.now += 800
    one.reconcile_once()
    env.vast.run(101, "198.51.100.55")
    one.reconcile_once()
    env.clock.now += 60
    one.reconcile_once()
    assert instance_ids(env) == [101]
    env.clock.now += 1
    one.reconcile_once()
    assert instance_ids(env) == [] and env.rules() == [] and one.state.is_blocked(11, env.clock())


def test_exited_or_error_candidate_is_destroyed_and_blocked(env):
    env.vast.offers = [offer(1, 11), offer(2, 12)]
    p = env.make()
    create(p)
    env.vast.instances[101]["actual_status"] = "exited"
    env.vast.instances[102]["status_msg"] = "Error response from daemon: pull access denied"
    p.reconcile_once()
    assert instance_ids(env) == []
    assert p.state.is_blocked(11, env.clock()) and p.state.is_blocked(12, env.clock())


@pytest.mark.parametrize("status, lines", [("weird", 1), ("rebooting", 0)])  # vast shows `rebooting` after a reboot of a worker
def test_a_status_that_is_no_failure_keeps_the_candidate_and_an_unknown_one_is_logged_once(env, one, caplog, status, lines):
    env.vast.instances[101]["actual_status"] = status
    one.reconcile_once()
    one.reconcile_once()
    assert instance_ids(env) == [101]
    assert sum("unknown vast actual_status" in r.message for r in caplog.records) == lines


def test_filled_slots_destroy_the_other_candidates_of_their_request(env):
    env.vast.offers = [offer(i, 10 + i) for i in range(1, 5)]
    p = env.make()
    slot_a, slot_b = create(p, count=2)  # candidates 101 and 103 point at slot_a, 102 and 104 at slot_b
    enroll(p, 101, slot_a)
    p.reconcile_once()
    assert instance_ids(env) == [101, 102, 103, 104]  # slot_b is free: any of them can fill it
    enroll(p, 103, slot_b)
    p.reconcile_once()
    assert instance_ids(env) == [101, 103] and p.is_running(slot_a) and p.is_running(slot_b)


def test_free_slot_stays_while_a_pending_candidate_of_its_type_remains(env):
    env.vast.offers = [offer(1, 11)]
    p = env.make(candidate_factor=1)
    _, slot_b = create(p, count=2)  # one rental for two slots
    p.reconcile_once()
    assert len(worker_nodes(p)) == 2  # the head may fill either slot
    enroll(p, 101, slot_b)
    p.reconcile_once()
    assert worker_nodes(p) == [slot_b]  # nothing is left for slot_a


def test_a_candidate_that_enrolls_while_the_pass_ends_its_finished_request_keeps_its_slot(env):
    """Seen in the local cluster tests under load: the pass picks the candidates of a finished request under the lock, then
    ends them one by one. The head server can enroll one of them into a free slot of another request in between. That
    worker must stay: it is no longer a candidate of a finished request."""
    env.vast.offers = [offer(i, 10 + i) for i in range(1, 7)]
    p = env.make()
    (slot_1,), (slot_2,), (slot_3,) = create(p), create(p), create(p)  # candidates 101-102, 103-104, 105-106
    for iid in range(101, 107):
        env.vast.run(iid, f"198.51.100.{iid}")
    p.reconcile_once()
    enroll(p, 101, slot_1)
    enroll(p, 104, slot_2)  # requests 1 and 2 have no free slot now: the pass ends 102, then 103
    # The head server's request thread wins the race for the free slot of request 3 while the pass destroys 102.
    env.vast.on_destroy = lambda iid: enroll(p, 103, slot_3)
    p.reconcile_once()
    assert 103 in instance_ids(env) and p.state.slots[slot_3].instance_id == 103
    assert 102 not in instance_ids(env)


@pytest.mark.parametrize("timeout", ["enrollment", "pull"])
def test_a_candidate_that_enrolls_while_the_pass_ends_it_for_a_timeout_stays_and_its_host_is_not_blocked(env, timeout):
    """The pass decides a timeout under the lock and ends the candidate after it releases the lock. The head server can
    enroll the candidate in between. That worker must stay, and its host must not be blocked."""
    env.vast.offers = [offer(1, 11), offer(2, 12)]
    p = env.make()
    (slot_id,) = create(p)  # candidates 101 and 102
    if timeout == "enrollment":
        env.vast.run(101, "198.51.100.55")
        env.vast.run(102, "198.51.100.56")
        p.reconcile_once()
        env.clock.now += 61
    else:
        env.clock.now += 901
    env.vast.instances[101]["actual_status"] = "exited"  # the pass ends 101 first, then 102 for the timeout
    # The head server's request thread enrolls 102 between the decision and the end, while the pass destroys 101.
    env.vast.on_destroy = lambda iid: enroll(p, 102, slot_id)
    p.reconcile_once()
    assert instance_ids(env) == [102] and p.state.slots[slot_id].instance_id == 102
    assert not p.state.is_blocked(12, env.clock())


def test_a_candidate_ended_between_its_first_running_pass_and_its_rule_leaves_no_rule(env, one):
    env.vast.run(101, "198.51.100.55")

    # No public seam reaches the gap between step 1 and step 2 of a pass (the clock is not read there, and a boto hook
    # fires after the check), so the test wraps `_sg_lock`. The assertions are on public behaviour only.
    class EndFirst:  # the autoscaler ends the slot just before the reconcile pass adds the rule
        def __init__(self, lock):
            self.lock, self.hook = lock, lambda: one.terminate_node(one.slot)

        def __enter__(self):
            hook, self.hook = self.hook, None
            if hook:
                hook()
            return self.lock.__enter__()

        def __exit__(self, *exc):
            return self.lock.__exit__(*exc)

    one._sg_lock = EndFirst(one._sg_lock)
    one.reconcile_once()
    assert instance_ids(env) == [] and one.state.ip_refs == {} and env.rules() == []


# ---- the reconcile pass: workers, orphans, vast failures ----

def test_worker_ip_change_exited_and_heartbeat_loss_destroy_the_worker(env):
    env.vast.offers = [offer(i, 10 + i) for i in range(1, 4)]
    p = env.make(candidate_factor=1)
    slots = [create(p)[0] for _ in range(3)]
    for iid in (101, 102, 103):
        env.vast.run(iid, f"198.51.100.{iid}")
    p.reconcile_once()
    for iid in (101, 102, 103):
        enroll(p, iid)
        p.state.candidates[iid].last_heartbeat = env.clock()
    p.reconcile_once()
    assert p.node_tags(slots[0])[TAG_RAY_NODE_STATUS] == "up-to-date" and p.is_running(slots[0])
    assert p.external_ip(slots[0]) == "198.51.100.101"
    env.vast.instances[101]["public_ipaddr"] = "203.0.113.77"
    env.vast.instances[102]["actual_status"] = "exited"
    env.vast.instances[103]["public_ipaddr"] = None  # an answer without the IP is no change of the IP
    env.clock.now += 300
    p.reconcile_once()
    assert instance_ids(env) == [103] and worker_nodes(p) == [slots[2]] and env.rules() == ["198.51.100.103/32"]
    assert env.vast.calls.count("destroy_instance") == 2  # the orphan sweep of this pass does not destroy them again
    assert not p.state.is_blocked(12, env.clock())  # it was a good host for a while
    env.clock.now += 1
    p.reconcile_once()
    assert instance_ids(env) == [] and env.rules() == []


def test_an_instance_ends_60_s_after_the_last_listing_that_had_it(env, one):
    env.vast.run(101, "198.51.100.55")
    one.reconcile_once()
    enroll(one, 101)
    env.clock.now += 290
    one.reconcile_once()
    for label, seconds, stays in (("edited-in-the-console", 10, True), (LABEL, 10, True), ("edited-in-the-console", 60, True),
                                  ("edited-in-the-console", 1, False)):
        env.vast.instances[101]["label"] = label
        env.clock.now += seconds
        one.state.candidates[101].last_heartbeat = env.clock.now
        one.reconcile_once()
        assert (101 in one.state.candidates) == stays


def test_a_new_rental_that_vast_never_lists_ends_after_60_s(env, one):
    env.vast.instances[101]["label"] = "listed-late"
    for seconds, stays in ((60, True), (1, False)):
        env.clock.now += seconds
        one.reconcile_once()
        assert (101 in one.state.candidates) == stays


def test_a_vast_outage_longer_than_the_missing_grace_ends_no_worker_and_no_candidate(env):
    env.vast.offers = [offer(1, 11), offer(2, 12)]
    p = env.make(candidate_factor=1)
    create(p), create(p)
    env.vast.run(101, "198.51.100.55")
    p.reconcile_once()
    enroll(p, 101)  # 101 is a worker, 102 stays a pending candidate
    env.vast.fail_list = True
    for _ in range(4):  # 2 min; an instance missing from good listings ends after 60 s
        env.clock.now += 30
        p.state.candidates[101].last_heartbeat = env.clock()
        p.reconcile_once()
    env.vast.fail_list = False
    p.reconcile_once()
    assert "destroy_instance" not in env.vast.calls and set(p.state.candidates) == {101, 102}


def test_orphan_sweep_destroys_an_unknown_labelled_instance_and_not_other_labels(env):
    p = env.make()
    env.vast.instances[7] = {"id": 7, "label": LABEL, "actual_status": "running", "public_ipaddr": "203.0.113.11"}
    env.vast.instances[8] = {"id": 8, "label": "someone-else", "actual_status": "running", "public_ipaddr": "203.0.113.12"}
    p.reconcile_once()
    assert instance_ids(env) == [8]


def test_startup_sweep_destroys_labelled_instances_and_rules_then_scales_from_zero(env, one):
    env.vast.run(101, "198.51.100.55")
    one.reconcile_once()
    assert env.rules() == ["198.51.100.55/32"]
    env.vast.instances[50] = {"id": 50, "label": "other", "actual_status": "running", "public_ipaddr": "203.0.113.11"}
    new = env.make()  # a restart: a new provider object on the same vast and group
    assert instance_ids(env) == [50] and env.rules() == []
    assert new.non_terminated_nodes({}) == ["head"]


def test_the_threads_serve_the_head_and_survive_a_failed_pass_until_close(env, tmp_path, monkeypatch):
    monkeypatch.setattr(ray_vast.provider, "RECONCILE_INTERVAL_S", 0.01)
    port, lock = reserve_ports(67)
    p = env.make(head_ip="127.0.0.1", port_a=port, port_b=port + 1, start_threads=True)
    ca = tmp_path / "secrets" / "ca.pem"
    get_ca = lambda: requests.get(f"https://127.0.0.1:{port}/ca.pem", verify=str(ca), timeout=5).content
    assert get_ca() == ca.read_bytes()
    env.vast.instances[7] = {"id": 7, "label": LABEL}  # an orphan
    bad_answers = [[None]]  # the first pass fails on an answer that is no instance
    listing = env.vast.list_instances
    monkeypatch.setattr(env.vast, "list_instances", lambda: bad_answers.pop() if bad_answers else listing())
    deadline = time.monotonic() + 10
    while 7 in env.vast.instances and time.monotonic() < deadline:
        time.sleep(0.01)
    assert bad_answers == [] and instance_ids(env) == []  # a dead thread would leave each orphan running
    p.close()
    lock.close()
    p._thread.join(5)
    assert not p._thread.is_alive()
    with pytest.raises(requests.ConnectionError):
        get_ca()


def test_the_head_server_tells_the_workers_if_prometheus_reads_their_metrics(env):
    assert (env.make().head_server.metrics, env.make(metrics=True).head_server.metrics) == (False, True)


def test_provider_start_logs_a_warning_when_the_ca_expires_soon(env, tmp_path, caplog):
    pki.write_head_files(tmp_path / "old", "198.51.100.9", now=datetime.now(timezone.utc) - timedelta(days=355))
    (tmp_path / "old" / "vast_api_key").write_text("k\n")
    env.make(secrets_dir=str(tmp_path / "old"))
    assert "the cluster CA expires on" in caplog.text


# ---- terminate, and the one ending path: the head server ends a candidate or worker through the provider ----

def test_terminate_of_a_free_slot_destroys_only_its_candidates_and_blocks_no_host(env):
    env.vast.offers = [offer(i, 10 + i) for i in range(1, 5)]
    p = env.make()
    slot_a, slot_b = create(p, count=2)
    p.terminate_node(slot_a)
    assert instance_ids(env) == [102, 104] and p.is_terminated(slot_a) and worker_nodes(p) == [slot_b]
    assert not p.state.is_blocked(11, env.clock())


def test_two_workers_on_one_ip_share_one_rule(env):
    env.vast.offers = [offer(1, 11), offer(2, 12)]
    p = env.make(candidate_factor=1)
    (a,), (b,) = create(p), create(p)
    for iid in (101, 102):
        env.vast.run(iid, "198.51.100.55")
    p.reconcile_once()
    enroll(p, 101), enroll(p, 102)
    assert env.rules() == ["198.51.100.55/32"] and p.state.ip_refs == {"198.51.100.55": 2}
    p.terminate_node(a)
    assert env.rules() == ["198.51.100.55/32"] and instance_ids(env) == [102]
    p.terminate_node(b)
    assert env.rules() == [] and instance_ids(env) == [] and p.state.ip_refs == {}
    p.terminate_node(b)  # a second terminate is harmless


GOOD_CHECKS = {"egress_ip_ok": True, "no_net_raw_admin": True, "own_netns": True, "shm_empty": True, "details": ""}
BAD_CHECKS = {**GOOD_CHECKS, "no_net_raw_admin": False}


@pytest.fixture
def identity_listeners():
    """10 listeners on 127.0.0.1, for the head's port check of a candidate whose public IP is 127.0.0.1."""
    socks = []
    for _ in range(10):
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        s.listen(16)
        socks.append(s)
    yield {str(70000 + i): s.getsockname()[1] for i, s in enumerate(socks)}
    for s in socks:
        s.close()


def running_candidate(env, p):
    """Rent one candidate for one new slot and let the provider see it running on 127.0.0.1. Return (slot, instance)."""
    [slot_id] = create(p)
    iid = max(p.state.candidates)
    env.vast.run(iid, "127.0.0.1")
    p.reconcile_once()
    return slot_id, iid


def head_enroll(env, p, iid, ports, checks=GOOD_CHECKS):
    token = env.vast.requests[iid - 101]["env"]["RAYVAST_JOIN_TOKEN"]
    body = {"instance_id": iid, "join_token": token, "checks": checks, "ports": ports, "cpu_count": 4, "cpu_quota": 3.84,
            "gpu_count": 1, "hairpin": True}
    return p.head_server.enroll(body, "127.0.0.1")


def test_a_candidate_the_head_refuses_is_destroyed_its_host_blocked_and_its_rule_removed(env, identity_listeners):
    env.vast.offers = [offer(1, 11), offer(2, 12)]
    p = env.make(candidate_factor=1)
    _, iid = running_candidate(env, p)
    assert env.rules() == ["127.0.0.1/32"]
    status, answer = head_enroll(env, p, iid, identity_listeners, BAD_CHECKS)
    assert status == 403 and "no_net_raw_admin" in answer["reason"]
    assert instance_ids(env) == [] and env.rules() == []
    create(p)
    assert rented_offers(env) == [1, 2]  # host 11 is blocked: the next rental skips it


def test_a_failed_port_check_blocks_the_host_even_when_the_autoscaler_ended_the_candidate_during_the_check(
        env, one, identity_listeners, monkeypatch):
    env.vast.run(101, "127.0.0.1")
    one.reconcile_once()
    ended = threading.Lock()

    def unreachable_after_a_terminate(address, timeout):  # the network: the autoscaler ends the node mid-check
        if ended.acquire(blocking=False):
            one.terminate_node(one.slot)
        raise OSError("unreachable")
    monkeypatch.setattr(socket, "create_connection", unreachable_after_a_terminate)
    status, answer = head_enroll(env, one, 101, identity_listeners)
    assert status == 403 and answer["reason"].startswith("port check failed")
    assert one.state.is_blocked(11, env.clock())


def test_a_worker_the_head_ends_loses_its_slot_at_once(env, one, identity_listeners):
    env.vast.run(101, "127.0.0.1")
    one.reconcile_once()
    assert head_enroll(env, one, 101, identity_listeners)[0] == 200
    peer_cert = {"subjectAltName": (("IP Address", "127.0.0.1"), ("URI", "rayvast:instance/101"))}
    status, _ = one.head_server.worker_request(
        "/report", {"instance_id": 101, "kind": "token_check", "ok": False, "reason": "open"}, peer_cert)
    assert status == 200 and instance_ids(env) == [] and env.rules() == []
    assert one.non_terminated_nodes({}) == ["head"]  # no reconcile pass needed


def test_two_parallel_refusals_of_one_candidate_end_it_once(env, identity_listeners, monkeypatch):
    env.vast.offers = [offer(1, 11), offer(2, 12)]
    p = env.make(candidate_factor=1)
    _, first = running_candidate(env, p)
    running_candidate(env, p)  # the second candidate on the same IP keeps the rule
    destroy = env.vast.destroy_instance
    monkeypatch.setattr(env.vast, "destroy_instance", lambda iid: (time.sleep(0.3), destroy(iid)))  # widen the race
    results = []
    threads = [threading.Thread(target=lambda: results.append(head_enroll(env, p, first, identity_listeners, BAD_CHECKS)[0]))
               for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert results == [403, 403]
    assert env.vast.calls.count("destroy_instance") == 1 and instance_ids(env) == [102]
    assert env.rules() == ["127.0.0.1/32"] and p.state.ip_refs == {"127.0.0.1": 1}


@pytest.mark.parametrize("by_the_head", [False, True])
@pytest.mark.parametrize("error, logged", [
    (VastError("DELETE /instances/101/: HTTP 500: busy"), "HTTP 500: busy"),
    (RuntimeError("raw text that may hold a secret"), "RuntimeError"),
])
def test_a_failed_destroy_is_tried_again_by_the_next_pass_and_logs_only_redacted_text(
        env, one, identity_listeners, caplog, monkeypatch, by_the_head, error, logged):
    env.vast.run(101, "127.0.0.1")
    one.reconcile_once()

    def fail(instance_id):
        raise error
    with monkeypatch.context() as m:
        m.setattr(env.vast, "destroy_instance", fail)
        if by_the_head:
            assert head_enroll(env, one, 101, identity_listeners, BAD_CHECKS)[0] == 403
        else:
            one.terminate_node(one.slot)
        assert 101 not in one.state.candidates and env.rules() == []  # the rule goes at once
        assert logged in caplog.text
        one.reconcile_once()  # the orphan sweep fails too
    assert "raw text" not in caplog.text and instance_ids(env) == [101]
    one.reconcile_once()
    assert instance_ids(env) == []


def test_a_rule_whose_removal_timed_out_stops_nothing_and_goes_with_the_next_pass(env, identity_listeners, monkeypatch):
    env.vast.offers = [offer(i, 10 + i) for i in range(1, 4)]
    p = env.make(candidate_factor=1)
    create(p), create(p)
    env.vast.run(101, "198.51.100.55")
    env.vast.run(102, "198.51.100.56")
    _, refused = running_candidate(env, p)

    def time_out(**kwargs):
        raise botocore.exceptions.ConnectTimeoutError(endpoint_url="https://ec2.us-west-2.amazonaws.com")
    with monkeypatch.context() as m:
        m.setattr(env.ec2, "revoke_security_group_ingress", time_out)
        assert head_enroll(env, p, refused, identity_listeners, BAD_CHECKS)[0] == 403
        env.vast.instances[101]["actual_status"] = env.vast.instances[102]["actual_status"] = "exited"
        p.reconcile_once()
        assert instance_ids(env) == [] and len(env.rules()) == 3
    p.reconcile_once()  # AWS answers again
    assert env.rules() == []


# ---- the rent-loop breaker ----

def test_three_refused_slots_in_a_row_stop_launches_of_that_node_type_for_10_min(env, identity_listeners, caplog):
    """A refusal leaves the free slot; the next reconcile pass removes it and counts it, once. So the third refusal in a row
    (not the second) stops the launches of the node type."""
    env.vast.offers = [offer(i, 10 + i) for i in range(1, 10)]
    p = env.make(candidate_factor=1)

    def refused_slot():
        slot_id, iid = running_candidate(env, p)  # raises when the breaker stops launches
        assert head_enroll(env, p, iid, identity_listeners, BAD_CHECKS)[0] == 403
        assert not p.is_terminated(slot_id)
        p.reconcile_once()
        assert p.is_terminated(slot_id)
    for _ in range(3):
        refused_slot()
    with pytest.raises(NodeLaunchException) as e:
        create(p)
    assert e.value.category == "repeated enrollment failures" and len(env.vast.requests) == 3
    assert any(r.levelname == "ERROR" and "no new launches of this type for 600 s" in r.getMessage() for r in caplog.records)
    p.terminate_node(create(p, node_type="cpu")[0])  # other types go on
    env.clock.now += 599
    with pytest.raises(NodeLaunchException):
        create(p)
    env.clock.now += 1
    refused_slot()
    assert len(create(p)) == 1  # the pause set the count to 0: 1 failure is not 3


def test_an_enrollment_resets_the_failure_count(env, identity_listeners):
    env.vast.offers = [offer(i, 10 + i) for i in range(1, 10)]
    p = env.make(candidate_factor=1)

    def fail_two_slots():
        for _ in range(2):
            _, iid = running_candidate(env, p)
            env.vast.instances[iid]["actual_status"] = "exited"
            p.reconcile_once()
    fail_two_slots()
    _, iid = running_candidate(env, p)
    assert head_enroll(env, p, iid, identity_listeners)[0] == 200
    fail_two_slots()
    assert len(create(p)) == 1  # 2 failures since the enrollment: no stop


# ---- a host whose workers end soon after enrollment ----

def end_worker(env, p, iid, way):
    """End the worker `iid` in one of the ways that the provider or the head server can see."""
    if way == "terminated by Ray":
        p.terminate_node(next(s.id for s in p.state.slots.values() if s.instance_id == iid))
    elif way == "token check":
        peer_cert = {"subjectAltName": (("IP Address", "127.0.0.1"), ("URI", f"rayvast:instance/{iid}"))}
        p.head_server.worker_request("/report", {"instance_id": iid, "kind": "token_check", "ok": False, "reason": "x"}, peer_cert)
    elif way == "exited":
        env.vast.instances[iid]["actual_status"] = "exited"
    elif way == "gone":
        del env.vast.instances[iid]
        env.clock.now += 61
    elif way == "IP changed":
        env.vast.instances[iid]["public_ipaddr"] = "203.0.113.77"
    else:
        env.clock.now += 301  # no heartbeat
    p.reconcile_once()
    assert iid not in p.state.candidates


@pytest.mark.parametrize("way", ["token check", "exited", "gone", "IP changed", "no heartbeat"])
def test_a_host_whose_workers_end_soon_after_enrollment_is_skipped_for_1_hour_after_the_second_one(
        env, identity_listeners, caplog, way):
    """Without this, the cheapest host can enroll and fail without end: each enrollment resets the rent-loop breaker."""
    env.vast.offers = [offer(1, 11), offer(2, 12)]
    p = env.make(candidate_factor=1)
    for _ in range(2):
        _, iid = running_candidate(env, p)
        assert p.state.candidates[iid].machine_id == 11  # one early end can be bad luck
        assert head_enroll(env, p, iid, identity_listeners)[0] == 200
        end_worker(env, p, iid, way)
    assert any("machine 11" in r.getMessage() and "skipped for 1 hour" in r.getMessage() for r in caplog.records)
    env.clock.now += 3599
    p.terminate_node(create(p)[0])
    env.clock.now += 1
    create(p)
    assert rented_offers(env) == [1, 1, 2, 1]


@pytest.mark.parametrize("way, minutes", [("terminated by Ray", 0), ("exited", 11)])
def test_a_worker_that_ray_ends_or_that_ran_longer_than_10_min_does_not_count_against_its_host(
        env, identity_listeners, way, minutes):
    env.vast.offers = [offer(1, 11), offer(2, 12)]
    p = env.make(candidate_factor=1)
    for _ in range(3):
        _, iid = running_candidate(env, p)
        assert head_enroll(env, p, iid, identity_listeners)[0] == 200
        env.clock.now += 60 * minutes
        p.state.candidates[iid].last_heartbeat = env.clock()
        end_worker(env, p, iid, way)
    assert rented_offers(env) == [1, 1, 1]
