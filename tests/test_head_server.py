import http.client
import logging
import socket
import ssl
import time
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest
import requests

from fakes.worker_world import reserve_ports
from ray_vast import head_server, pki
from ray_vast.head_server import HeadServer
from ray_vast.state import Candidate, ClusterState, Slot

JOIN_TOKEN = "a1" * 32  # the provider makes 64 lowercase hex characters
TOKEN = "cluster-token-SECRET-2222"
GOOD_CHECKS = {"egress_ip_ok": True, "no_net_raw_admin": True, "own_netns": True, "shm_empty": True, "details": ""}
MISSING = object()


@pytest.fixture(scope="module")
def running(tmp_path_factory):
    """One head server for the module (its start makes RSA keys, its stop waits). `env` gives it a new state for each test."""
    tmp = tmp_path_factory.mktemp("head_server")
    ca_cert, ca_key = pki.make_ca()
    head_cert, head_key = pki.make_leaf(ca_cert, ca_key, "127.0.0.1")
    for name, data in (("ca.pem", ca_cert), ("head.pem", head_cert), ("head.key", head_key)):
        (tmp / name).write_bytes(data)
    # The ports come from a port block of the fake worker world, so a bootstrap test in another process never gets them.
    port_a, port_lock = reserve_ports(67)
    server = HeadServer(None, None, ca_cert, ca_key, tmp / "head.pem", tmp / "head.key", TOKEN, b"SHIM", b"print('boot')", "127.0.0.1",
                        port_a, port_a + 1, "c1", metrics=True, routes_path=tmp / "agent_routes")
    server.start()
    socks = []  # 64 local listening sockets that stand in for the identity ports on the public IP
    for _ in range(64):
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        s.listen(1024)  # nobody accepts: each enrollment leaves one connection in the queue
        socks.append(s)
    yield SimpleNamespace(server=server, ca_cert=ca_cert, ca_key=ca_key, ca_file=str(tmp / "ca.pem"), tmp=tmp,
                          url_a=f"https://127.0.0.1:{port_a}", url_b=f"https://127.0.0.1:{port_a + 1}",
                          ports={str(70000 + i): s.getsockname()[1] for i, s in enumerate(socks)})
    server.stop()
    port_lock.close()
    for s in socks:
        s.close()


@pytest.fixture
def env(running):
    """`ended` records what the head server gives to the provider's one ending path: (instance, block kind). The real path
    (destroy, block, rule removal) is tested with the head server in test_provider.py."""
    running.state, running.ended, running.now = ClusterState(), [], 1000.0
    running.server.state = running.state
    running.server.end = lambda cand, reason, block_kind=None: running.ended.append((cand.instance_id, block_kind))
    running.server.clock = lambda: running.now
    return running


def add_candidate(env, instance_id, slot_id="slot-1", ip="127.0.0.1", gpus=1, cpus=8):
    """A candidate that the provider has seen `running` with `ip` (ip None: not seen running yet)."""
    if slot_id not in env.state.slots:
        env.state.add_slot(Slot(slot_id, "gpu"))
    env.state.add_candidate(Candidate(instance_id, slot_id, 1, 7, "gpu", public_ip=ip, join_token=JOIN_TOKEN, gpus=gpus, cpus=cpus))


def enroll(env, instance_id, **fields):
    """POST /enroll with a good body, changed by `fields` (MISSING removes a field)."""
    body = {"instance_id": instance_id, "join_token": JOIN_TOKEN, "checks": GOOD_CHECKS, "ports": env.ports, "cpu_count": 16,
            "cpu_quota": 7.68, "gpu_count": 1, "hairpin": True, **fields}
    return requests.post(f"{env.url_a}/enroll", json={k: v for k, v in body.items() if v is not MISSING}, verify=env.ca_file, timeout=30)


def closed_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]  # nothing listens on it after the close


def test_a_good_enrollment_gives_the_files_and_the_cert_opens_port_b(env):
    add_candidate(env, 11)
    resp = enroll(env, 11)
    assert resp.status_code == 200, resp.text
    answer = resp.json()
    cert_pem, key_pem = answer.pop("cert_pem"), answer.pop("key_pem")
    assert answer == {"slot_id": "slot-1", "node_type": "gpu", "token": TOKEN, "shim_b64": "U0hJTQ==", "gcs_address": "127.0.0.1:6379",
                      "metrics": True, "num_cpus": 8}  # the node type's declared CPU, not the container's 7.68 cores
    slot = env.state.slots["slot-1"]
    assert (slot.status, slot.instance_id, env.state.enrolled, env.ended) == ("setting-up", 11, {11}, [])
    routes = [f"127.0.0.1 {env.ports['70004']}", f"127.0.0.1 {env.ports['70005']}"]  # the two agents, before the worker starts Ray
    assert (env.tmp / "agent_routes").read_text().splitlines()[1:] == sorted(routes)
    (env.tmp / "node.pem").write_text(cert_pem)
    (env.tmp / "node.key").write_text(key_pem)
    beat = requests.post(f"{env.url_b}/heartbeat", json={"instance_id": 11}, verify=env.ca_file, timeout=30,
                         cert=(str(env.tmp / "node.pem"), str(env.tmp / "node.key")))
    assert beat.status_code == 200 and env.state.candidates[11].last_heartbeat == 1000.0


def test_a_second_enrollment_is_refused_and_never_ends_the_worker(env):
    add_candidate(env, 11)
    assert enroll(env, 11).status_code == 200
    assert env.state.candidates[11].join_token is None
    for fields in ({}, {"checks": {**GOOD_CHECKS, "shm_empty": False}}, {"ports": {**env.ports, "70005": closed_port()}}):
        resp = enroll(env, 11, **fields)
        assert (resp.status_code, resp.json()["reason"]) == (403, "already enrolled")
    assert env.ended == [] and 11 in env.state.candidates


def test_ca_and_bootstrap_are_served_on_port_a(env):
    get = lambda path: requests.get(env.url_a + path, verify=env.ca_file, timeout=30)
    assert get("/ca.pem").content == env.ca_cert and get("/bootstrap").content == b"print('boot')"
    assert env.server.bootstrap_sha256 == "fa8196cd37ef904decb437400646a1d984feaf5c050efee114f8a8d619008ba0"
    assert get("/head.key").status_code == 404


@pytest.mark.parametrize("instance_id, ip, token, reason", [
    (99, "127.0.0.1", JOIN_TOKEN, "not a candidate"),
    (11, "10.9.9.9", "b2" * 32, "source IP does not match the instance public IP"),
    *[(11, "127.0.0.1", token, "join token is not valid for this instance") for token in ("b2" * 32, "", 12345, MISSING)],
])
def test_a_request_that_does_not_prove_who_it_is_gets_403_and_ends_nothing(env, instance_id, ip, token, reason):
    """The sender can be someone who only knows the instance ID, so a destroy would let them end a candidate."""
    add_candidate(env, 11, ip=ip)
    resp = enroll(env, instance_id, join_token=token)
    assert (resp.status_code, resp.json()["reason"]) == (403, reason)
    assert env.ended == [] and env.state.enrolled == set()


def test_a_candidate_without_a_join_token_cannot_enroll(env):
    add_candidate(env, 11)
    env.state.candidates[11].join_token = None
    assert enroll(env, 11, join_token=None).status_code == 403 and env.state.enrolled == set()


def test_candidate_not_seen_running_yet_gets_503_and_can_enroll_later(env):
    add_candidate(env, 11, ip=None)
    assert enroll(env, 11).status_code == 503 and env.ended == [] and env.state.enrolled == set()
    env.state.candidates[11].public_ip = "127.0.0.1"  # the provider's next reconcile pass sees it running
    assert enroll(env, 11).status_code == 200


@pytest.mark.parametrize("fields", [
    *[{"ports": {str(70000 + i): 30000 + i for i in ids}} for ids in (range(9), [*range(10), 11], range(65))],
    {"ports": {str(70000 + i): 30000 for i in range(10)}}, {"ports": {str(70000 + i): 65530 + i for i in range(10)}}, {"ports": []},
    {"cpu_count": 0}, {"cpu_count": 5000}, {"gpu_count": -1}, {"gpu_count": 65}, {"checks": "x"}, {"gpu_count": MISSING},
    *[{"cpu_quota": bad} for bad in (True, "7.68", 0, 5000.0)], {"hairpin": None}, {"hairpin": 1},
], ids=lambda fields: "-".join(fields))
def test_a_body_with_a_bad_value_is_a_400(env, fields):
    add_candidate(env, 11)
    assert enroll(env, 11, **fields).status_code == 400 and env.ended == [] and env.state.enrolled == set()


@pytest.mark.parametrize("body, length", [(b"{", 1), (b"[1]", 3), (b"", 2 << 20), (b"", -1)], ids=["no JSON", "no object", "too big", "no end"])
def test_a_body_that_is_no_small_json_object_is_a_400(env, body, length):
    """Anyone on a worker IP can reach port A: the server answers without a wait for a body that is too big for its memory."""
    connection = http.client.HTTPSConnection("127.0.0.1", env.server.port_a, timeout=5, context=ssl.create_default_context(cafile=env.ca_file))
    connection.request("POST", "/enroll", body, {"Content-Length": str(length)})
    assert connection.getresponse().status == 400
    connection.close()


def test_a_worker_with_fewer_identity_ports_enrolls(env):
    # The provider rents min(64, the offer's direct_port_count) identity ports, so a worker can have 10 to 64.
    add_candidate(env, 11)
    assert enroll(env, 11, ports=dict(list(env.ports.items())[:10])).status_code == 200


def test_a_candidate_whose_slot_is_gone_takes_a_free_slot_of_its_node_type(env):
    add_candidate(env, 11, slot_id="slot-gone")
    env.state.remove_slot("slot-gone")
    env.state.remove_slot("slot-1")
    env.state.add_slot(Slot("slot-2", "cpu"))
    env.state.add_slot(Slot("slot-3", "gpu"))
    assert enroll(env, 11).json()["slot_id"] == "slot-3"


def test_candidates_fill_the_free_slots_of_their_node_type_and_the_next_one_is_ended(env):
    for instance_id in (11, 12, 13):
        add_candidate(env, instance_id)
    env.state.add_slot(Slot("slot-2", "cpu"))
    env.state.add_slot(Slot("slot-3", "gpu"))
    assert [enroll(env, i).json().get("slot_id") for i in (11, 12)] == ["slot-1", "slot-3"]
    last = enroll(env, 13)
    assert (last.status_code, last.json()["reason"], env.ended) == (403, "no free slot", [(13, None)])


# Two workers can share one public IP, each in its own network namespace. One reaches the other only through hairpin
# NAT on that IP. The worker measures it on its own listener and sends `hairpin`. One "no" is enough for the IP.
@pytest.mark.parametrize("first, second", [(True, False), (False, True)])
def test_an_ip_without_hairpin_takes_one_worker_at_a_time(env, first, second):
    for instance_id in (11, 12, 13):
        add_candidate(env, instance_id, slot_id=f"slot-{instance_id}")
    assert enroll(env, 11, hairpin=first).status_code == 200
    refused = enroll(env, 12, hairpin=second)
    assert refused.status_code == 403 and "no hairpin NAT on public IP 127.0.0.1" in refused.json()["reason"]
    assert env.ended == [(12, None)]  # no block: the host is fine for a worker alone on its IP
    assert env.state.slots["slot-12"].instance_id is None
    env.state.remove_candidate(11)  # the provider ended the worker
    assert enroll(env, 13).status_code == 200


def test_two_candidates_without_hairpin_on_one_ip_that_enroll_at_once_give_one_worker(env):
    for instance_id in (11, 12):
        add_candidate(env, instance_id, slot_id=f"slot-{instance_id}")
    with ThreadPoolExecutor(2) as pool:
        codes = sorted(pool.map(lambda i: enroll(env, i, hairpin=False).status_code, (11, 12)))
    assert codes == [200, 403] and len(env.ended) == 1


@pytest.mark.parametrize("change", [
    lambda state: state.mark_enrolled(11),  # a parallel request of the same worker won
    lambda state: state.remove_candidate(11),  # the provider ended the candidate
], ids=["enrolled", "ended"])
def test_a_candidate_that_enrolls_or_ends_during_the_port_check_takes_no_slot_and_gets_no_secret(env, monkeypatch, change):
    add_candidate(env, 11)
    connect = socket.create_connection

    def change_then_connect(address, *args, **kwargs):
        with env.state.lock:
            if address[1] == env.ports["70000"]:
                change(env.state)
        return connect(address, *args, **kwargs)
    monkeypatch.setattr(socket, "create_connection", change_then_connect)
    body = {"instance_id": 11, "join_token": JOIN_TOKEN, "checks": GOOD_CHECKS, "ports": env.ports, "cpu_count": 16, "cpu_quota": None,
            "gpu_count": 1, "hairpin": True}
    status, answer = env.server.enroll(body, "127.0.0.1")
    assert (status, set(answer)) == (403, {"reason"})
    assert env.state.slots["slot-1"].instance_id is None and env.ended == []


@pytest.mark.parametrize("declared, fields, reason, block_kind", [
    *[({}, {"checks": {**GOOD_CHECKS, name: False, "details": "x"}}, f"worker checks failed: {name} ('x')", kind) for name, kind in (
        ("no_net_raw_admin", "security"), ("own_netns", "security"), ("shm_empty", "security"), ("egress_ip_ok", "network"))],
    ({}, {"checks": {}}, "worker checks failed: no_net_raw_admin, own_netns, shm_empty, egress_ip_ok ('')", "security"),
    # A 1-GPU rental saw the 4 GPUs of the host. Fewer GPUs is a broken host; more can be another tenant's GPUs.
    ({"gpus": 2}, {"gpu_count": 1}, "GPU count: the container has 1, the node type declares 2", "security"),
    ({"gpus": 1}, {"gpu_count": 4}, "GPU count: the container has 4, the node type declares 1", "security"),
    # vast gives a quota of 0.96 x cpu_cores_effective. The cores are the smaller of the affinity and the quota.
    ({"cpus": 8}, {"cpu_count": 16, "cpu_quota": 7.19}, "CPU: the container has 7.19 cores, the node type declares 8", "security"),
    ({"cpus": 8}, {"cpu_count": 7, "cpu_quota": None}, "CPU: the container has 7 cores, the node type declares 8", "security"),
    ({"cpus": 8}, {"cpu_count": 4, "cpu_quota": 16.0}, "CPU: the container has 4 cores, the node type declares 8", "security"),
])
def test_a_host_that_fails_a_check_is_refused_ended_and_blocked(env, declared, fields, reason, block_kind):
    add_candidate(env, 11, **declared)
    resp = enroll(env, 11, **fields)
    assert resp.status_code == 403 and resp.json()["reason"].startswith(reason)
    assert env.ended == [(11, block_kind)] and env.state.enrolled == set()


def test_a_host_with_an_unreachable_port_is_refused_ended_and_blocked(env):
    add_candidate(env, 11)
    resp = enroll(env, 11, ports={**env.ports, "70005": closed_port()})
    assert (resp.status_code, resp.json()["reason"]) == (403, "port check failed: 1 of 64 ports unreachable")
    assert env.ended == [(11, "network")]


@pytest.mark.parametrize("cpus, gpus, affinity, quota", [(8, 1, 16, 7.2), (8, 0, 8, None), (0, 1, 1, 0.24)])
def test_at_least_90_percent_of_the_declared_cpu_enrolls(env, cpus, gpus, affinity, quota):
    add_candidate(env, 11, cpus=cpus, gpus=gpus)
    resp = enroll(env, 11, cpu_count=affinity, cpu_quota=quota, gpu_count=gpus)
    assert resp.status_code == 200 and resp.json()["num_cpus"] == cpus and env.ended == []


def test_an_unexpected_error_is_a_500_that_shows_only_the_type_in_the_log(env, caplog):
    def fail(*args):
        raise RuntimeError(f"a message with {TOKEN}")
    add_candidate(env, 11)
    env.server.end = fail
    resp = enroll(env, 11, gpu_count=4)
    assert resp.status_code == 500 and "RuntimeError" in caplog.text
    assert TOKEN not in resp.text + caplog.text


# --- port B: heartbeat and reports, with the node cert ----------------------------------------------------------------------

def cert_files(env, ip, instance_id, ca=None):
    paths = env.tmp / "w.pem", env.tmp / "w.key"
    for path, data in zip(paths, pki.make_leaf(*(ca or (env.ca_cert, env.ca_key)), ip, instance_id=instance_id)):
        path.write_bytes(data)
    return tuple(map(str, paths))


@pytest.fixture
def post(env):
    """Worker 11 on 10.0.0.5 is enrolled. Return a function that posts to port B with its cert."""
    add_candidate(env, 11, slot_id="slot-11", ip="10.0.0.5")
    env.state.mark_enrolled(11)
    env.state.slots["slot-11"].instance_id = 11
    session = requests.Session()
    session.cert, session.verify = cert_files(env, "10.0.0.5", 11), env.ca_file
    yield lambda path, **body: session.post(env.url_b + path, json={"instance_id": 11, **body}, timeout=30)
    session.close()


@pytest.mark.parametrize("cert_ip, cert_instance, claimed", [
    ("10.0.0.5", 12, 11),  # another worker on the same IP
    ("10.0.0.9", 11, 11),
    ("10.0.0.5", 13, 13),  # a candidate that never enrolled
])
def test_a_heartbeat_with_a_cert_that_is_not_of_the_claimed_worker_is_403(env, post, cert_ip, cert_instance, claimed):
    add_candidate(env, 13, ip="10.0.0.5")
    resp = requests.post(f"{env.url_b}/heartbeat", json={"instance_id": claimed}, verify=env.ca_file, timeout=30,
                         cert=cert_files(env, cert_ip, cert_instance))
    assert resp.status_code == 403 and env.state.candidates[claimed].last_heartbeat is None


@pytest.mark.parametrize("rogue", [False, True], ids=["no cert", "cert of another CA"])
def test_port_b_refuses_a_client_without_a_cert_of_the_cluster(env, post, rogue):
    cert = cert_files(env, "10.0.0.5", 11, ca=pki.make_ca()) if rogue else None
    with pytest.raises(requests.exceptions.RequestException):
        requests.post(f"{env.url_b}/heartbeat", json={"instance_id": 11}, verify=env.ca_file, cert=cert, timeout=30)


def test_stalled_client_does_not_block_the_server(env):
    with socket.create_connection(("127.0.0.1", env.server.port_a)):  # connects, never sends a hello
        assert requests.get(f"{env.url_a}/ca.pem", verify=env.ca_file, timeout=5).status_code == 200


def test_a_flood_from_one_ip_holds_at_most_32_connections_and_none_after_the_deadline(env, monkeypatch):
    """Without the limits, one host takes all file descriptors of the head, and then every worker loses its heartbeat."""
    monkeypatch.setattr(head_server, "CONNECTION_TIMEOUT_S", 3)
    ctx = ssl.create_default_context(cafile=env.ca_file)

    def get_ca(source_ip):
        conn = http.client.HTTPSConnection("127.0.0.1", env.server.port_a, context=ctx, timeout=5, source_address=(source_ip, 0))
        try:
            conn.request("GET", "/ca.pem")
            return conn.getresponse().status
        except OSError:
            return "refused"
        finally:
            conn.close()

    def is_open(sock):
        try:
            sock.sendall(b"a")  # one byte at a time: no single read of the server times out
            sock.setblocking(False)
            return sock.recv(1) != b""
        except (BlockingIOError, ssl.SSLWantReadError):
            return True
        except OSError:
            return False
        finally:
            sock.settimeout(5)

    held = [socket.create_connection(("127.0.0.1", env.server.port_a), timeout=5) for _ in range(16)]  # no TLS handshake
    try:
        for _ in range(16):
            held.append(ctx.wrap_socket(socket.create_connection(("127.0.0.1", env.server.port_a), timeout=5), server_hostname="127.0.0.1"))
            held[-1].sendall(b"POST /report HTTP/1.1\r\nX: ")
        assert (get_ca("127.0.0.1"), get_ca("127.0.0.2")) == ("refused", 200)
        assert all(is_open(s) for s in held[16:])
        end = time.monotonic() + 10
        while sum(is_open(s) for s in held[16:]) or get_ca("127.0.0.1") != 200:
            assert time.monotonic() < end, "a connection is still open long after its deadline"
            time.sleep(0.2)
        # The 16 without a handshake are closed too: all 32 places are free again.
        assert all(s.recv(1) == b"" for s in held[:16])
    finally:
        for s in held:
            s.close()


def test_only_a_token_check_that_did_not_pass_ends_the_worker(env, post):
    assert post("/report", kind="token_check", ok=True, reason="").status_code == 200
    assert post("/report", kind="destroy", ok=False, reason="x").status_code == 200  # the worker destroys itself
    assert env.ended == []
    for body in ({"ok": False, "reason": "bad"}, {}):
        assert post("/report", kind="token_check", **body).status_code == 200
    assert env.ended == [(11, "early end")] * 2


@pytest.mark.parametrize("port", ["A", "B"])
def test_a_long_report_is_logged_short_with_its_error_line(env, post, caplog, port):
    # Once the log cut a traceback before its last line, the one that names the error.
    reason = "unexpected error:\nTraceback (most recent call last):\n" + '  File "x.py", line 1, in main\n' * 20 + (
        "RuntimeError: can't start new thread")
    if port == "A":  # before the enrollment: anyone can send it
        body = {"instance_id": 11, "kind": "destroy", "reason": reason}
        assert requests.post(f"{env.url_a}/report", json=body, verify=env.ca_file, timeout=30).status_code == 200
    else:
        post("/report", kind="destroy", reason=reason)
    [line] = [r.getMessage() for r in caplog.records if "Traceback" in r.getMessage()]
    assert "unexpected error" in line and "RuntimeError: can" in line and "start new thread" in line  # repr: can\'t
    assert len(line) < 300 and "\n" not in line and env.ended == []


def test_no_secret_reaches_the_log(env, caplog):
    caplog.set_level(logging.DEBUG)
    add_candidate(env, 11)
    add_candidate(env, 12)
    answer = enroll(env, 11).json()
    enroll(env, 12, join_token="wrong-token-SECRET-3333")
    assert "enrolled instance 11" in caplog.text  # the log is not empty
    for secret in (JOIN_TOKEN, "wrong-token-SECRET-3333", TOKEN, answer["key_pem"].split("\n")[1]):
        assert secret not in caplog.text


# --- the process-limit warning ----------------------------------------------------------------------------------------------

CALM = {"pids_current": 1152, "pids_max": 1280, "pids_refused": 0, "ports_in_use": 3, "ports_total": 25}  # pids: exactly 90%


def limit_lines(caplog):
    return [r.getMessage() for r in caplog.records if "process limit" in r.getMessage()]


@pytest.mark.parametrize("status", [
    {}, CALM, {**CALM, "pids_current": "x"}, {**CALM, "pids_refused": True}, {**CALM, "ports_total": None, "ports_in_use": "25"}])
def test_a_heartbeat_below_the_limits_or_with_bad_status_values_counts_and_does_not_warn(env, post, caplog, status):
    assert post("/heartbeat", **status).status_code == 200
    assert env.state.candidates[11].last_heartbeat == 1000.0 and limit_lines(caplog) == []


def test_the_warning_names_the_slot_that_the_worker_fills_and_the_numbers(env, post, caplog):
    env.state.slots["slot-11"].instance_id = None
    env.state.add_slot(Slot("slot-99", "gpu", instance_id=11))
    post("/heartbeat", **{**CALM, "pids_current": 1279, "pids_refused": 7, "ports_in_use": 25})
    [line] = limit_lines(caplog)
    for part in ("worker slot-99 (instance 11, ip 10.0.0.5)", "7 refused forks/threads (+7)", "pids 1279 of 1280", "in use 25 of 25",
                 "https://duc-ph.github.io/ray-vast/how-to/troubleshoot/#a-worker-is-at-its-process-limit"):
        assert part in line


@pytest.mark.parametrize("status", [{**CALM, "ports_in_use": 25}, {**CALM, "pids_current": 1153}], ids=["ports", "pids"])
def test_full_ports_or_high_pids_warn_at_most_once_in_five_minutes(env, post, caplog, status):
    for seconds, warnings in ((0, 1), (299, 1), (1, 2)):
        env.now += seconds
        post("/heartbeat", **status)
        assert len(limit_lines(caplog)) == warnings


def test_rising_refusals_warn_at_most_once_a_minute_with_the_rise_since_the_last_warning(env, post, caplog):
    for seconds, refused, warnings in ((0, 3, 1), (30, 9, 1), (30, 9, 2), (60, 9, 2)):
        env.now += seconds
        post("/heartbeat", **{**CALM, "pids_refused": refused})
        assert len(limit_lines(caplog)) == warnings
    assert "9 refused forks/threads (+6)" in limit_lines(caplog)[1]
