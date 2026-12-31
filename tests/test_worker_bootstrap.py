"""Worker bootstrap: parsers, and the whole bootstrap run as a subprocess against the fake head and fake vast.

The bootstrap runs under `python -I -S` (stdlib only: no site-packages, so no ray). Its Ray child is the fake
`ray.scripts.scripts` of tests/fakes/fake_ray_pkg, found through PYTHONPATH.
"""
import ast
import ctypes
import importlib.util
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from fakes.worker_world import BOOTLOADER_PATH, BOOTSTRAP_PATH, FAKE_RAY_DIR, World, die_with_parent

spec = importlib.util.spec_from_file_location("rayvast_bootstrap", BOOTSTRAP_PATH)
bootstrap = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bootstrap)

# Fast clock: every bootstrap timer is divided by 30 (heartbeat every 1 s, heartbeat timeout 10 s).
FAST = {"RAYVAST_TIME_SCALE": "30", "RAYVAST_SKIP_HOST_CHECKS": "1"}


def wait_for(condition, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.1)
    return False


class Run:
    """The bootstrap in a subprocess, with its stdout in a file."""

    def __init__(self, world, tmp_path, argv=None, **env_overrides):
        self.world = world
        self.ray_out = tmp_path / "ray_out.json"
        self.dir = tmp_path / "rayvast"  # RAYVAST_DIR: not the fixed /tmp/rayvast, so test runs can overlap
        self.stdout_path = tmp_path / "stdout.txt"
        # RAYVAST_CGROUP_DIR: the host's own cgroup must not decide the test. Default: cgroup v1, 2 cores, no process limit.
        no_pids_limit = tmp_path / "cgroup-none"
        (no_pids_limit / "cpu").mkdir(parents=True, exist_ok=True)
        (no_pids_limit / "cpu" / "cpu.cfs_quota_us").write_text("200000\n")
        (no_pids_limit / "cpu" / "cpu.cfs_period_us").write_text("100000\n")
        env = world.env()
        env.update(
            PATH=os.environ["PATH"], PYTHONPATH=str(FAKE_RAY_DIR), FAKE_RAY_OUT=str(self.ray_out),
            RAYVAST_DIR=str(self.dir), RAYVAST_CGROUP_DIR=str(no_pids_limit), **FAST
        )
        env.update(env_overrides)
        env = {k: v for k, v in env.items() if v is not None}  # an override of None removes the variable
        with open(self.stdout_path, "w") as out:
            self.proc = subprocess.Popen(
                argv or [sys.executable, "-I", "-S", str(BOOTSTRAP_PATH)], env=env,
                stdout=out, stderr=subprocess.STDOUT, start_new_session=True,
                preexec_fn=die_with_parent,  # noqa: PLW1509 - only the child can set its parent-death signal
            )

    @property
    def stdout(self):
        return self.stdout_path.read_text()

    @property
    def ray(self):
        return json.loads(self.ray_out.read_text())


@pytest.fixture
def new_world(tmp_path):
    """Return a function that makes a World (not started: change the fake head first, then `start()` it)."""
    worlds = []

    def make(**kwargs):
        w = World(tmp_path / f"world{len(worlds)}", **kwargs)
        runs = []
        w.run = lambda **overrides: runs.append(Run(w, tmp_path, **overrides)) or runs[-1]
        w.runs = runs
        worlds.append(w)
        return w

    yield make
    # The (fake) ray child of a killed bootstrap goes to PID 1. In some containers PID 1 never reaps it, and the dead
    # child then keeps its process group, which the session check reports as a leak. So this process adopts it.
    linux = sys.platform.startswith("linux")
    set_child_subreaper = 36  # PR_SET_CHILD_SUBREAPER
    if linux:
        ctypes.CDLL(None).prctl(set_child_subreaper, 1, 0, 0, 0)
    try:
        for w in worlds:
            for r in w.runs:
                try:
                    os.killpg(r.proc.pid, signal.SIGKILL)  # the bootstrap and its (fake) ray child
                except ProcessLookupError:
                    pass
                r.proc.wait()
                try:
                    while True:
                        os.waitpid(-r.proc.pid, 0)  # the rest of the process group
                except ChildProcessError:
                    pass
            w.stop()
    finally:
        if linux:
            ctypes.CDLL(None).prctl(set_child_subreaper, 0, 0, 0, 0)


@pytest.fixture
def world(new_world):
    w = new_world()
    w.start()
    return w


def test_bootstrap_imports_only_stdlib():
    tree = ast.parse(BOOTSTRAP_PATH.read_text())
    imported = {
        alias.name.split(".")[0] for node in ast.walk(tree) if isinstance(node, ast.Import) for alias in node.names
    } | {node.module.split(".")[0] for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)}
    assert imported <= set(sys.stdlib_module_names)


def test_bootloader_is_small_posix_sh_that_one_sh_c_argument_can_carry():
    text = BOOTLOADER_PATH.read_text()
    assert len(text.encode()) < 2048
    assert subprocess.run(["sh", "-n", str(BOOTLOADER_PATH)], check=False).returncode == 0
    assert "'" not in text.replace("-c '", "").rstrip().rstrip("'")  # one single-quoted block, so `sh -c` can carry it


@pytest.mark.slow
def test_enrolls_and_starts_ray_with_the_right_flags_and_env(world, tmp_path):
    world.head.num_cpus = 5  # the node type declares CPU 5; the container has a quota of 2 cores
    run = world.run(FAKE_RAY_AGENT_STATUS="503,401")
    assert wait_for(lambda: world.head.bodies("B", "/heartbeat") and run.ray_out.exists()), run.stdout
    enroll = world.head.bodies("A", "/enroll")[0]
    assert enroll["instance_id"] == 424242
    assert enroll["join_token"] == world.join_token
    assert "container_api_key" not in enroll and world.api_key not in json.dumps(enroll)
    assert enroll["ports"] == {str(70000 + i): world.port_base + i for i in range(64)}
    assert set(enroll["checks"]) == {"egress_ip_ok", "no_net_raw_admin", "own_netns", "shm_empty", "details"}
    assert enroll["cpu_count"] == len(os.sched_getaffinity(0)) and enroll["cpu_quota"] == 2.0
    assert enroll["gpu_count"] == 0
    assert enroll["hairpin"] is True  # its own listener got the nonce through the public IP (127.0.0.1 here)

    p = world.port_base
    argv = run.ray["argv"]
    assert argv[:2] == ["start", "--block"]
    assert set(argv[2:]) == {
        f"--address={world.head_ip}:6379", "--node-ip-address=127.0.0.1",
        f"--node-manager-port={p}", f"--object-manager-port={p + 1}", f"--metrics-export-port={p + 2}",
        f"--dashboard-agent-grpc-port={p + 3}", f"--dashboard-agent-listen-port={p + 4}",
        f"--runtime-env-agent-port={p + 5}",
        "--worker-port-list=" + ",".join(str(p + i) for i in range(6, 64)),
        "--num-cpus=5", "--num-gpus=0",  # Ray gets the declared CPU; the head checked the quota
    }
    env = run.ray["env"]
    assert env["RAY_CLOUD_INSTANCE_ID"] == "slot-1" and env["RAY_NODE_TYPE_NAME"] == "worker"
    assert env["RAY_USE_TLS"] == "1" and env["RAY_AUTH_MODE"] == "token"
    assert env["RAY_TLS_SERVER_CERT"] == f"{run.dir}/node.pem" and env["RAY_TLS_SERVER_KEY"] == f"{run.dir}/node.key"
    assert env["RAY_TLS_CA_CERT"] == f"{run.dir}/ca.pem" and env["RAY_AUTH_TOKEN_PATH"] == f"{run.dir}/token"
    assert env["LD_PRELOAD"] == f"{run.dir}/librayvast_shim.so"
    assert env["RAYVAST_PUBLIC_IP"] == "127.0.0.1" and env["RAYVAST_PRIVATE_IP"] == world.head_ip
    assert env["RAYVAST_LOCALHOST_PORTS"] == f"{p + 4},{p + 5}"
    assert env["RAYVAST_OWN_PORTS"] == ",".join(str(p + i) for i in range(64))
    assert env["RAY_num_workers_soft_limit"] == "5"  # min(the declared CPU 5, 58 ports // 2)
    assert env["RAY_num_grpc_internal_threads"] == "4" and env["RAY_worker_maximum_startup_concurrency"] == "8"
    assert "CONTAINER_API_KEY" not in env and "RAYVAST_JOIN_TOKEN" not in env
    assert world.api_key not in env.values() and world.join_token not in env.values()
    assert "RAY_AUTH_SKIP_METRICS" not in env  # the metrics port is open to the internet: it needs the token

    assert oct(os.stat(run.dir).st_mode & 0o777) == "0o700"
    for name in ("ca.pem", "node.pem", "node.key", "token", "librayvast_shim.so"):
        assert oct(os.stat(f"{run.dir}/{name}").st_mode & 0o777) == "0o600", name
    assert Path(run.dir / "token").read_text() == world.token

    beat = world.head.bodies("B", "/heartbeat")[-1]
    assert beat["pids_max"] is None and beat["pids_refused"] is None and beat["ports_total"] == 58
    assert wait_for(lambda: world.head.bodies("B", "/report")), run.stdout  # the 503 was not the answer: it asked again
    report = world.head.bodies("B", "/report")[0]
    assert (report["kind"], report["ok"]) == ("token_check", True)


@pytest.mark.slow
def test_a_worker_whose_public_ip_does_not_lead_back_to_it_reports_no_hairpin_and_still_enrolls(new_world):
    world = new_world(public_ip="192.0.2.1")  # a documentation address: the nonce never reaches its own listener
    world.start()
    run = world.run()
    assert wait_for(lambda: world.head.bodies("B", "/heartbeat")), run.stdout
    assert world.head.bodies("A", "/enroll")[0]["hairpin"] is False


@pytest.mark.slow
def test_a_worker_without_identity_port_70000_still_sends_its_ports_to_the_head(world):
    # The head decides about the ports (it refuses this port map with a 400). The hairpin check must not stop the worker.
    world.head.refuse_enroll = True
    run = world.run(VAST_TCP_PORT_70000=None)
    assert wait_for(lambda: world.head.bodies("A", "/enroll")), run.stdout
    enroll = world.head.bodies("A", "/enroll")[0]
    assert "70000" not in enroll["ports"] and enroll["hairpin"] is True  # tested on the first mapped port


@pytest.mark.parametrize("cpus, pids_max, identity_ports, ports, soft_limit", [
    # The soft limit is at most half the ports: idle workers must leave ports free for a new kind of worker.
    (48, None, 64, 58, 29), (4, None, 64, 58, 4), (48, 3328, 64, 48, 24), (48, 1299, 64, 14, 7), (48, 1300, 64, 15, 7),
    (48, 100, 64, 4, 2),  # the minimum of 4 worker ports
    # A node type with CPU 0: Ray's own soft limit for `--num-cpus=0` is 0 too (the default is the CPU count).
    (0, None, 64, 58, 0),
    # At most the mapped identity ports minus the 6 fixed ports.
    (48, 1280, 30, 14, 7), (48, 3328, 30, 24, 12), (48, None, 10, 4, 2),
])
def test_worker_ports_fit_the_pids_limit_and_the_mapped_ports_and_the_soft_limit_leaves_free_ports(
        cpus, pids_max, identity_ports, ports, soft_limit):
    assert bootstrap.worker_ports_and_soft_limit(cpus, pids_max, identity_ports) == (ports, soft_limit)


@pytest.mark.slow
def test_a_worker_with_20_identity_ports_enrolls_them_and_gives_ray_14_worker_ports(new_world):
    world = new_world(identity_ports=20)
    world.start()
    run = world.run()
    assert wait_for(lambda: world.head.bodies("B", "/heartbeat") and run.ray_out.exists()), run.stdout
    p = world.port_base
    assert world.head.bodies("A", "/enroll")[0]["ports"] == {str(70000 + i): p + i for i in range(20)}
    assert "--worker-port-list=" + ",".join(str(p + i) for i in range(6, 20)) in run.ray["argv"]
    assert world.head.bodies("B", "/heartbeat")[-1]["ports_total"] == 14


def cgroup_dir(tmp_path, layout, pids_max, events="max 17\n"):
    """A fake cgroup directory with 2 cores and the pids files in the place of cgroup v1 or v2."""
    cgroup = tmp_path / "cgroup"
    pids = cgroup if layout == "v2" else cgroup / "pids"
    pids.mkdir(parents=True)
    if layout == "v2":
        (cgroup / "cpu.max").write_text("200000 100000\n")
        (cgroup / "cgroup.controllers").write_text("cpu pids\n")
    else:
        (cgroup / "cpu").mkdir()
        (cgroup / "cpu" / "cpu.cfs_quota_us").write_text("200000\n")
        (cgroup / "cpu" / "cpu.cfs_period_us").write_text("100000\n")
    (pids / "pids.max").write_text(pids_max)
    (pids / "pids.current").write_text("1203\n")
    (pids / "pids.events").write_text(events)
    return cgroup


@pytest.mark.slow
def test_a_worker_port_that_an_outbound_connection_uses_or_left_in_time_wait_counts_as_in_use(world, tmp_path):
    # Seen in a live run: the identity ports are in the kernel's ephemeral range. An outbound connection had a worker
    # port as its local port (ESTABLISHED, no listener), so the heartbeat said 57 of 58 while Ray had no free port, and
    # the head wrote no WARNING. The TIME_WAIT of an outbound connection also blocks a new listener on that port, and
    # Ray's free-port check (a plain bind) fails on it.
    cgroup = cgroup_dir(tmp_path, "v2", "1280\n")
    run = world.run(RAYVAST_CGROUP_DIR=str(cgroup), FAKE_RAY_LISTEN_WORKER_PORTS="3", FAKE_RAY_CONNECT_FROM_WORKER_PORTS="1",
                    FAKE_RAY_TIME_WAIT_WORKER_PORTS="1")
    assert wait_for(lambda: len(world.head.bodies("B", "/heartbeat")) >= 2), run.stdout
    assert world.head.bodies("B", "/heartbeat")[-1]["ports_in_use"] == 5


@pytest.mark.slow
def test_a_host_without_ipv6_still_counts_the_worker_ports_in_use(world, tmp_path, monkeypatch):
    """The kernel of such a host has no /proc/net/tcp6. Here a copy of the bootstrap runs with an `open` that does not find it."""
    copy = tmp_path / "bootstrap.py"
    copy.write_text("""
def open(file, *args, _open=open, **kwargs):
    if file == "/proc/net/tcp6":
        raise FileNotFoundError(2, "No such file or directory", file)
    return _open(file, *args, **kwargs)
""" + Path(BOOTSTRAP_PATH).read_text())
    monkeypatch.setattr(sys.modules[__name__], "BOOTSTRAP_PATH", copy)
    cgroup = cgroup_dir(tmp_path, "v2", "1280\n")
    run = world.run(RAYVAST_CGROUP_DIR=str(cgroup), FAKE_RAY_LISTEN_WORKER_PORTS="3")  # 1 on IPv6, 2 on IPv4
    assert wait_for(lambda: len(world.head.bodies("B", "/heartbeat")) >= 2), run.stdout
    assert world.head.bodies("B", "/heartbeat")[-1]["ports_in_use"] == 2


@pytest.mark.slow
@pytest.mark.parametrize("layout", ["v2", "v1"])
def test_a_pids_limit_gives_fewer_worker_ports_and_the_heartbeat_reports_the_limit(world, tmp_path, layout):
    # cgroup v2 can also write a `max.imposed` line; only the `max` line counts the refusals.
    cgroup = cgroup_dir(tmp_path, layout, "1280\n", events="max.imposed 5\nmax 17\n")
    world.head.metrics = True  # provider.metrics
    run = world.run(RAYVAST_CGROUP_DIR=str(cgroup), FAKE_RAY_LISTEN_WORKER_PORTS="3")  # 1 on IPv6, 2 on IPv4
    assert wait_for(lambda: len(world.head.bodies("B", "/heartbeat")) >= 2), run.stdout
    p = world.port_base
    assert "--worker-port-list=" + ",".join(str(p + i) for i in range(6, 6 + 14)) in run.ray["argv"]
    assert run.ray["env"]["RAY_num_workers_soft_limit"] == "2"
    assert run.ray["env"]["RAY_AUTH_SKIP_METRICS"] == "1"  # Prometheus sends no token to the metrics port
    assert world.head.bodies("A", "/enroll")[0]["cpu_quota"] == 2.0  # cpu.max (v2) or cpu.cfs_quota_us (v1)
    beat = world.head.bodies("B", "/heartbeat")[-1]
    assert beat == {"instance_id": 424242, "pids_current": 1203, "pids_max": 1280, "pids_refused": 17,
                    "ports_in_use": 3, "ports_total": 14}
    start_line = next(line for line in run.stdout.splitlines() if "pids.max" in line)
    assert start_line == (f"bootstrap: limits: pids.max 1280 (cgroup {layout}), cpus 2, processes at once 10, "
                          "worker ports 14, soft limit 2, grpc threads 4, startup concurrency 8")


@pytest.mark.slow
@pytest.mark.parametrize("layout, files", [
    ("v1", {"cpu/cpu.cfs_quota_us": "-1\n"}), ("v1", {"cpu/cpu.cfs_period_us": "0\n"}), ("v2", {"cpu.max": "max 100000\n"})])
def test_a_cgroup_without_limits_reports_none(world, tmp_path, layout, files):
    cgroup = cgroup_dir(tmp_path, layout, "max\n")
    for name, text in files.items():
        (cgroup / name).write_text(text)
    run = world.run(RAYVAST_CGROUP_DIR=str(cgroup))
    assert wait_for(lambda: world.head.bodies("B", "/heartbeat")), run.stdout
    assert world.head.bodies("A", "/enroll")[0]["cpu_quota"] is None
    beat = world.head.bodies("B", "/heartbeat")[-1]
    assert beat["pids_max"] is None and beat["pids_refused"] is None and beat["ports_total"] == 58


@pytest.mark.slow
@pytest.mark.parametrize("missing", ["CONTAINER_ID", "CONTAINER_API_KEY"])
def test_without_the_vast_instance_variables_pid_1_logs_and_waits_instead_of_exiting(world, tmp_path, missing):
    # PID 1 must not exit: vast would start the container again in a loop. The provider's time limits end the instance.
    run = world.run(**{missing: None})
    assert wait_for(lambda: "is not set" in run.stdout, timeout=10), run.stdout
    time.sleep(2)
    assert run.proc.poll() is None and world.head.events == [] and world.vast.destroys == []
    assert missing in run.stdout and world.api_key not in run.stdout


@pytest.mark.slow
def test_token_check_is_reported_failed_when_an_agent_port_lets_a_tokenless_request_in(world, tmp_path):
    world.run(FAKE_RAY_AGENT_STATUS="200")
    assert wait_for(lambda: world.head.bodies("B", "/report"), timeout=40)
    report = world.head.bodies("B", "/report")[0]
    assert (report["kind"], report["ok"]) == ("token_check", False)


@pytest.mark.slow
def test_head_refusing_enrollment_destroys_at_once_without_starting_ray(world, tmp_path):
    world.head.refuse_enroll = True
    world.vast.delete_statuses = [500, 429]  # it tries again until vast accepts
    run = world.run()
    assert wait_for(lambda: world.vast.destroys)
    assert world.vast.bad_auth == 0
    report = world.head.bodies("A", "/report")[0]
    assert report["kind"] == "destroy" and "refused" in report["reason"]
    assert "container_api_key" not in report and world.api_key not in json.dumps(report)
    assert not run.ray_out.exists()


@pytest.mark.slow
def test_an_unexpected_error_destroys_the_instance(world):
    world.head.num_cpus = "many"  # an answer that the bootstrap does not expect
    run = world.run()
    assert wait_for(lambda: world.vast.destroys), run.stdout
    assert "unexpected error" in run.stdout


@pytest.mark.slow
@pytest.mark.parametrize("head_is_up", [False, True])
def test_a_worker_that_cannot_enroll_before_the_deadline_destroys_itself(new_world, head_is_up):
    """The head is gone, or it answers each /enroll with 503. It cannot end the instance, so the worker must."""
    world = new_world()
    world.head.enroll_503s = 10**6
    if head_is_up:
        world.start()
    else:
        world.vast.start()
        world.started = True  # so that the cleanup stops it
    run = world.run(RAYVAST_TIME_SCALE="150")
    assert wait_for(lambda: world.vast.destroys), run.stdout
    assert "enrollment deadline" in run.stdout and ("503" in run.stdout) == head_is_up


@pytest.mark.slow
def test_wrong_ca_fingerprint_destroys_before_any_enrollment(world, tmp_path):
    world.run(RAYVAST_CA_SHA256="0" * 64)
    assert wait_for(lambda: world.vast.destroys)
    assert world.head.bodies("A", "/enroll") == []


@pytest.mark.slow
@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGINT, signal.SIGHUP])
def test_a_signal_reports_then_destroys_and_the_process_stays_alive_and_prints_no_secret(world, sig):
    run = world.run()
    assert wait_for(lambda: world.head.bodies("B", "/report")), run.stdout
    run.proc.send_signal(sig)
    assert wait_for(lambda: world.vast.destroys)
    destroy_report = next(e for e in world.head.events if e[1] == "B" and e[3] and e[3].get("kind") == "destroy")
    assert sig.name in destroy_report[3]["reason"]
    assert destroy_report[0] < world.vast.destroys[0][0]
    time.sleep(1)
    assert run.proc.poll() is None  # never exits: vast stops the container after the delete
    node_key = Path(run.dir / "node.key").read_text()
    for secret in (world.api_key, world.join_token, world.token, node_key.splitlines()[1]):
        assert secret not in run.stdout
    assert "destroying this instance" in run.stdout


@pytest.mark.slow
def test_ray_exit_destroys_with_its_exit_code(world, tmp_path):
    world.run(FAKE_RAY_EXIT_AFTER="2", FAKE_RAY_EXIT_CODE="3")
    assert wait_for(lambda: world.vast.destroys)
    reports = [e[3] for e in world.head.events if e[1] == "B" and e[3] and e[3].get("kind") == "destroy"]
    assert "code 3" in reports[0]["reason"]


@pytest.mark.slow
def test_heartbeats_stop_then_destroy_after_the_timeout_and_not_before(world, tmp_path):
    world.run(RAYVAST_TIME_SCALE="100")  # the timeout is 300 s / 100 = 3 s
    assert wait_for(lambda: world.head.bodies("B", "/heartbeat"))
    world.head.answer_heartbeats = False
    stopped = time.monotonic()
    time.sleep(1.5)
    assert world.vast.destroys == []
    assert wait_for(lambda: world.vast.destroys, timeout=10)
    assert 2.9 <= world.vast.destroys[0][0] - stopped <= 6
    reports = [e[3] for e in world.head.events if e[1] == "B" and e[3] and e[3].get("kind") == "destroy"]
    assert "heartbeat" in reports[0]["reason"]


@pytest.mark.slow
def test_heartbeat_403_destroys_at_once(world):
    world.run()
    assert wait_for(lambda: world.head.bodies("B", "/heartbeat"))
    world.head.enrolled.clear()  # the head forgot this worker (for example, after a restart)
    assert wait_for(lambda: world.vast.destroys, timeout=5)


@pytest.mark.slow
def test_enroll_503_is_retried_until_the_head_accepts(world, tmp_path):
    world.head.enroll_503s = 2
    run = world.run()
    assert wait_for(lambda: world.head.bodies("B", "/heartbeat")), run.stdout  # retry period is 10 s / 30
    assert len(world.head.bodies("A", "/enroll")) == 3
    assert world.vast.destroys == []


def answer(status, body=b"", **headers):
    """A handler for `serve_once` that gives one fixed answer."""
    def handle(handler):
        handler.send_response(status)
        for name, value in headers.items():
            handler.send_header(name, value)
        handler.send_header("Content-Length", str(len(body)))
        handler.end_headers()
        handler.wfile.write(body)
    return handle


def serve_once(handler_body):
    """A plain HTTP server on a free port; `handler_body(handler)` answers GET and DELETE. Return (server, url)."""
    import http.server

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            handler_body(self)

        do_DELETE = do_GET

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
    return server, f"http://127.0.0.1:{server.server_address[1]}"


@pytest.mark.slow
def test_a_ca_pem_with_a_second_cert_behind_the_real_one_is_not_trusted(new_world):
    """`PEM_cert_to_DER_cert` can stop at the first base64 padding: then real+rogue PEM has the real fingerprint.

    Python 3.12.3 does this. Python 3.13.16 decodes both certs, so the fingerprint differs. Both must refuse it.
    """
    from datetime import datetime, timedelta, timezone

    from cryptography import x509
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import ed25519
    from cryptography.x509.oid import NameOID

    from ray_vast import pki

    # The forgery needs a real CA whose base64 ends in padding. An ECDSA signature has a random DER length, so an ECDSA
    # CA is unpadded by chance (the test then failed about 3 runs in 100). An Ed25519 signature is always 64 bytes, so
    # this CA has the same DER length (223 bytes, 2 padding chars) in every run.
    key = ed25519.Ed25519PrivateKey.generate()
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "c")])
    now = datetime.now(timezone.utc)
    cert = (
        x509.CertificateBuilder().subject_name(name).issuer_name(name).public_key(key.public_key())
        .serial_number(1).not_valid_before(now - timedelta(days=1)).not_valid_after(now + timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True).sign(key, None)
    )
    padded_ca = cert.public_bytes(serialization.Encoding.PEM)
    assert len(cert.public_bytes(serialization.Encoding.DER)) % 3 != 0
    world = new_world()
    world.ca_pem = padded_ca
    rogue_dir = world.pki_dir.parent / "rogue"
    rogue_ca, _ = pki.write_head_files(rogue_dir, "127.0.0.1")
    forged = padded_ca + rogue_ca
    world.head.served_ca = forged
    world.head.tls_dir = rogue_dir  # the head cert is signed by the rogue CA only
    world.start()
    run = world.run()
    assert wait_for(lambda: world.vast.destroys)
    assert "does not hold exactly one certificate" in run.stdout
    assert world.head.bodies("A", "/enroll") == []


@pytest.mark.slow
def test_a_trickling_server_hits_the_total_time_limit_and_holds_at_most_one_thread_for_each_url():
    # Each call thread counts against pids.max. A call that timed out leaves its thread reading the trickle; the next
    # call to the same URL (the next heartbeat) must fail at once and not start a second thread.
    def trickle(handler):
        handler.send_response(200)
        handler.send_header("Content-Length", "20")
        handler.end_headers()
        for _ in range(20):
            handler.wfile.write(b"x")
            handler.wfile.flush()
            time.sleep(0.5)

    server, url = serve_once(trickle)
    try:
        started = time.monotonic()
        with pytest.raises(TimeoutError):
            bootstrap.call(url, None, timeout=1)
        assert time.monotonic() - started < 6
        threads = threading.active_count()
        for _ in range(3):
            with pytest.raises(bootstrap.NET_ERRORS):
                bootstrap.call(url, None, timeout=1)
        assert threading.active_count() == threads
    finally:
        server.shutdown()


def test_the_signal_handler_ignores_all_three_signals_before_it_raises():
    previous = {sig: signal.getsignal(sig) for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP)}
    try:
        with pytest.raises(bootstrap.Stop):
            bootstrap.on_signal(signal.SIGTERM, None)
        assert [signal.getsignal(sig) for sig in previous] == [signal.SIG_IGN] * 3
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


def run_destroy(monkeypatch, answers, report_ctx):
    """Run `destroy` with `call` and `sleep` replaced (the network and the clock). Return the calls and the sleeps."""
    previous = {sig: signal.getsignal(sig) for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP)}
    answers, calls, sleeps = iter(answers), [], []

    class Done(BaseException):
        pass

    def fake_call(url, ctx, body=None, **kwargs):
        calls.append((url, body, kwargs.get("method")))
        answer = next(answers)
        if isinstance(answer, Exception):
            raise answer
        return answer

    def fake_sleep(seconds):
        sleeps.append(seconds)
        if seconds >= 3600:
            raise Done

    monkeypatch.setattr(bootstrap, "call", fake_call)
    monkeypatch.setattr(bootstrap.time, "sleep", fake_sleep)
    state = bootstrap.SimpleNamespace(instance_id=7, api_key="k", vast_api="http://vast.invalid", scale=30.0,
                                      report_url="https://head/report" if report_ctx else None, report_ctx=report_ctx)
    try:
        with pytest.raises(Done):
            bootstrap.destroy(state, "the reason")
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)
    return calls, sleeps


@pytest.mark.parametrize("report", [(200, b""), RuntimeError("odd")])
def test_destroy_reports_without_the_key_then_deletes_until_vast_says_that_the_instance_is_gone(monkeypatch, report):
    calls, sleeps = run_destroy(monkeypatch, [report, RuntimeError("odd"), (500, b""), (429, b""), (404, b"")], object())
    assert calls[0] == ("https://head/report", {"instance_id": 7, "kind": "destroy", "reason": "the reason"}, None)
    assert [(url, method) for url, _, method in calls[1:]] == [("http://vast.invalid/instances/7/", "DELETE")] * 4
    assert sleeps == [bootstrap.DESTROY_RETRY_S / 30.0] * 3 + [3600]


def test_destroy_without_a_report_channel_still_deletes(monkeypatch):
    calls, _ = run_destroy(monkeypatch, [(200, b"{}")], None)
    assert [method for _, _, method in calls] == ["DELETE"]


def test_gpu_count_is_the_nvidia_device_nodes_of_the_container_only():
    # A 1-GPU rental on a 4-GPU host had these /dev entries (and 4 entries in /proc/driver/nvidia/gpus)
    c5 = ["nvidia-modeset", "nvidia-uvm", "nvidia-uvm-tools", "nvidia3", "nvidiactl", "null", "shm"]
    assert bootstrap.count_gpus(c5) == 1
    assert bootstrap.count_gpus(["nvidia0", "nvidia1", "nvidia-caps", "nvidiactl", "nvidia10"]) == 3
    assert bootstrap.count_gpus(["null", "zero", "shm"]) == 0


def test_capbnd_parse_reads_the_bounding_set():
    text = "CapInh:\t0\nCapEff:\t0000000000000000\nCapBnd:\t00000000a80425fb\n"
    assert bootstrap.parse_capbnd(text) == 0xA80425FB  # CapEff is 0 here (non-root); the bounding set is not
    assert bootstrap.parse_capbnd(text) & (3 << 12) != 0  # docker default has NET_RAW (bit 13)
    assert bootstrap.parse_capbnd("CapBnd:\t00000000a80405fb\n") & (3 << 12) == 0  # after --cap-drop NET_RAW
    with pytest.raises(ValueError):
        bootstrap.parse_capbnd("CapEff:\t0\n")


def test_the_hairpin_check_passes_after_a_silent_foreign_connection_that_came_first():
    # A port scanner can connect to the identity port before the check. It sends nothing; it must not use up the time limit.
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(16)
    port = listener.getsockname()[1]
    scanner = socket.create_connection(("127.0.0.1", port))
    try:
        started = time.monotonic()
        assert bootstrap.hairpin_ok("127.0.0.1", port, listener, timeout=5, read_timeout=0.5)
        assert time.monotonic() - started < 2
    finally:
        scanner.close()
        listener.close()


def test_the_hairpin_check_fails_when_the_public_ip_does_not_lead_to_the_listener():
    listener, other = socket.socket(), socket.socket()
    for s in (listener, other):
        s.bind(("127.0.0.1", 0))
        s.listen(16)
    try:  # the "public IP and port" lead to another listener (a neighbor), not to ours
        assert not bootstrap.hairpin_ok("127.0.0.1", other.getsockname()[1], listener, timeout=0.5, read_timeout=0.2)
    finally:
        listener.close()
        other.close()


def test_egress_ip_tries_the_next_echo_url_after_a_non_200():
    bad_server, bad_url = serve_once(answer(500, b"server down"))
    good_server, good_url = serve_once(answer(200, b"192.0.2.4\n"))
    try:
        assert bootstrap.egress_ip([bad_url, good_url]) == "192.0.2.4"
        assert bootstrap.egress_ip([bad_url]) is None
    finally:
        bad_server.shutdown()
        good_server.shutdown()


def test_calls_use_no_redirect_and_no_proxy_so_the_vast_key_stays_on_its_host(monkeypatch):
    seen = []
    target_server, target_url = serve_once(lambda handler: (seen.append(handler.headers.get("Authorization")), answer(200)(handler)))
    redirect_server, redirect_url = serve_once(answer(302, Location=target_url))
    monkeypatch.delenv("no_proxy", raising=False)
    monkeypatch.setenv("http_proxy", target_url)  # an image can set it
    try:
        status, _ = bootstrap.call(redirect_url, None, headers={"Authorization": "Bearer secret"})  # urllib follows GET redirects
    finally:
        redirect_server.shutdown()
        target_server.shutdown()
    assert status == 302 and seen == []


BOOTLOADER = ["sh", "-c", BOOTLOADER_PATH.read_text()]  # as the provider's `args` run it; `import ray` works through the fake


@pytest.mark.slow
def test_bootloader_with_a_wrong_bootstrap_hash_destroys_its_instance_and_does_not_exit(world):
    world.vast.delete_statuses = [500]  # it tries again: an instance that stays costs money
    run = world.run(argv=BOOTLOADER, RAYVAST_BOOTSTRAP_SHA256="0" * 64)
    assert wait_for(lambda: world.vast.destroys)
    assert world.vast.destroys[0][1] == world.instance_id
    time.sleep(1)
    assert run.proc.poll() is None
    assert world.head.bodies("A", "/ca.pem") == []  # the downloaded bootstrap never ran


@pytest.mark.slow
def test_bootloader_retries_the_download_until_the_head_is_up(new_world):
    world = new_world()  # not started: the first download is refused
    run = world.run(argv=BOOTLOADER)
    time.sleep(3)
    assert run.proc.poll() is None and world.vast.destroys == []
    # vast shows this log also when the head is gone: without this line, nobody can see why the instance does not enroll.
    assert "rayvast: download failed: [Errno 111] Connection refused" in run.stdout
    world.start()
    assert wait_for(lambda: world.head.bodies("A", "/enroll"), timeout=30), run.stdout
    assert world.vast.destroys == []


@pytest.mark.slow
def test_bootloader_gives_up_a_trickling_download_after_its_total_time_limit(new_world):
    world = new_world()
    world.head.trickle_bootstrap = True
    world.start()
    run = world.run(argv=BOOTLOADER)
    downloads = lambda: [e for e in world.head.events if e[2] == "/bootstrap"]
    assert wait_for(lambda: len(downloads()) >= 2, timeout=70), run.stdout  # 30 s limit + 10 s pause, then a retry
    assert run.proc.poll() is None and world.vast.destroys == []


def test_a_call_that_cannot_start_its_thread_is_a_transient_network_error(monkeypatch):
    # Under the container's pids limit, `threading.Thread.start` raises RuntimeError("can't start new thread").
    # Only the heartbeat time limit may end a worker, so the watchdog must see a failed call (NET_ERRORS).
    def no_thread(self):
        raise RuntimeError("can't start new thread")

    monkeypatch.setattr(bootstrap.threading.Thread, "start", no_thread)
    with pytest.raises(bootstrap.NET_ERRORS):
        bootstrap.call("http://127.0.0.1:9/", None, timeout=1)
