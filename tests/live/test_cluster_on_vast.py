"""The cluster life cycle on vast: 2 GPU node types x 2 workers, k = 2, run as the restricted IAM user, in us-east-2 with
a t3.medium head, no top-level max_workers. Order: up and scale, then a hold of 4 workers for the checks on each worker,
then the destructive tests (signals to PID 1, head loss). The teardown of the cluster (conftest.group_lifetime) checks the
`down`.
About 2 h; vast about $2, EC2 about $0.10."""
import json
import re
import subprocess
import threading
import time

import boto3
import pytest

from cluster import ADMIN_PROFILE, BIN, JOBS
from libraries_setup import expected_limits, host_facts
from livejob import workdir
from liverun import wait_until
from ray_vast.provider import PENDING_STATUSES


def worker_rules(cluster):
    ec2 = boto3.Session(profile_name=ADMIN_PROFILE, region_name=cluster.region).client("ec2")
    groups = ec2.describe_security_groups(Filters=[{"Name": "tag:ray-vast-cluster", "Values": [cluster.name]}])["SecurityGroups"]
    return sum(1 for g in groups for p in g["IpPermissions"] for r in p.get("IpRanges", []) if r.get("Description") == f"ray-vast:{cluster.name}")


@pytest.fixture(scope="module")
def session_env(lifecycle):
    with lifecycle.tunnel() as env:
        yield env


@pytest.fixture(scope="module")
def hold(lifecycle, session_env):
    """4 workers held by a placement group (hold.py) for the tests after the scale test. Stopped at the end of the module. No HOLD_READY in
    1800 s is an error of each test that uses it."""
    job = lifecycle.job(session_env, ["python", "hold.py", "4"], name="hold", working_dir=workdir(JOBS / "hold.py"), wait=False)
    ready = wait_until(job.logs, 1800, done=lambda log: "HOLD_READY" in log, poll_s=20)
    if not ready:
        job.stop()
        raise RuntimeError(f"the hold job printed no HOLD_READY in 1800 s ({ready.error or 'no error'})")
    yield job
    job.stop()


def test_up_as_the_restricted_user_in_another_region(record, lifecycle, restricted_user):
    if lifecycle.up_output is None:
        pytest.skip("--keep-cluster reused a running cluster: this run had no `up`")
    up = lifecycle.up_output
    record.evidence("up.txt", up["stdout"] + up["stderr"])
    record.evidence("iam_commands.log", (restricted_user.log).read_text())
    record.data("up_s", up["wall_s"])
    record.check("up as the restricted user exits 0", up["returncode"] == 0, up["wall_s"])
    ec2 = boto3.Session(profile_name=ADMIN_PROFILE, region_name="us-east-2").client("ec2")
    head = ec2.describe_instances(InstanceIds=[lifecycle.state["head_instance_id"]])["Reservations"][0]["Instances"][0]
    record.check("the head runs in us-east-2 with t3.medium", head["Placement"]["AvailabilityZone"].startswith("us-east-2") and
         head["InstanceType"] == "t3.medium", (head["Placement"]["AvailabilityZone"], head["InstanceType"]))
    role = boto3.Session(profile_name=ADMIN_PROFILE).client("iam").get_role(RoleName=f"ray-vast-{lifecycle.name}")["Role"]
    record.check("the head role has the boundary", role.get("PermissionsBoundary", {}).get("PermissionsBoundaryArn", "").endswith(
        ":policy/ray-vast-head-boundary"), "")


def test_scale_up_over_two_node_types_then_idle_scale_down(record, lifecycle, session_env):
    """4 one-GPU tasks in a STRICT_SPREAD group over 2 node types; then idle scale-down to 0."""
    rules_seen = []
    stop = threading.Event()

    def sample_rules():
        while not stop.is_set():
            try:
                rules_seen.append((time.time(), worker_rules(lifecycle)))
            except Exception:  # noqa: BLE001, S110 - one bad sample must not end the sampling
                pass
            stop.wait(15)
    threading.Thread(target=sample_rules, daemon=True).start()
    t_submit = time.time()
    w = lifecycle.window()
    job = lifecycle.job(session_env, ["python", "spread_gpu_tasks.py"], record.dir, name="spread_gpu_tasks",
                        working_dir=workdir(JOBS / "spread_gpu_tasks.py"), timeout=2400)
    status = job.status
    t_end = time.time()
    results = [json.loads(line) for line in job.log.splitlines() if line.startswith("{")]
    record.check("spread_gpu_tasks SUCCEEDED with 4 containers", status == "SUCCEEDED" and len({r["container_id"] for r in results}) == 4, status)
    record.check("both node types", {r["node_type"] for r in results} == {"gpu-a", "gpu-b"}, sorted({str(r["node_type"]) for r in results}))
    for r in results:
        record.check(f"bundle {r['bundle']}: 1 GPU, gpu_ids [0]", r["gpu_ids"] == [0] and r["nvidia_smi"].count("GPU ") == 1,
             (r["gpu_ids"], r["nvidia_smi"][:80]))
    # idle scale-down: all instances gone within idle_timeout_minutes (2) + 120 s
    idle = wait_until(w.vast_now, t_end + 120 + 420 - time.time(), done=lambda seen: not seen, poll_s=15)
    t_zero = time.time()
    stop.set()
    # The cost guide: Ray removes a worker after `idle_timeout_minutes` (2) idle. 300 s more is a safety bound for the
    # autoscaler loop, the drain and the destroy; the time is data.
    record.data("idle_to_zero_s", round(t_zero - t_end))
    record.check("idle scale-down to 0 within idle_timeout + 300 s", idle.ok and t_zero - t_end <= 420,
         round(t_zero - t_end))
    time.sleep(20)
    rules_after = worker_rules(lifecycle)
    record.data("rules_seen_max", max((n for _, n in rules_seen), default=None))
    record.check("worker rules were added and are all revoked", max((n for _, n in rules_seen), default=0) >= 1 and rules_after == 0,
         (max((n for _, n in rules_seen), default=0), rules_after))
    lines = w.lines()
    record.evidence("monitor_slice.log", "\n".join(lines))
    events = w.events(lines=lines)
    rows = [r for r in lifecycle.timeline if r["t"] >= t_submit - 5 and "instances" in r]
    rented = set(w.vast_seen())
    peak = max((sum(i.get("dph_total") or 0 for i in r["instances"]) for r in rows), default=0)
    enroll_s = w.enroll_seconds()
    record.data("rented", len(rented))
    record.data("peak_dph", round(peak, 3))
    record.data("enroll_s_from_first_running_sample", enroll_s)
    # Ray asks for one more slot when both candidates of a slot fail.
    slots = sum(int(n) for n in re.findall(r"create (\d+) x gpu-[ab]: rented", "\n".join(lines)))
    record.check("rentals <= candidate_factor (2) x slots", 4 <= len(rented) <= 2 * slots, (len(rented), slots))
    record.check("peak $/h below max_dollars_per_hour (3.0)", peak <= 3.0, round(peak, 3))
    # A candidate that does not enroll 1 min after the provider sees it `running` is ended. This suite's
    # own 10 s samples of vast differ from the provider's by up to 15 s either way: -15 to 75 s.
    record.check("enroll within 1 min of running (-15 to 75 s on the suite's samples)",
         enroll_s and max(enroll_s.values()) <= 75 and min(enroll_s.values()) >= -15, enroll_s)
    pull = [e.line for e in events if e.kind == "ending" and e.cause == "pull_limit"]
    record.check("no candidate ended on the pull limit", not pull, pull[:2])
    missing = [e.line for e in events if e.kind == "ending" and e.cause == "gone_from_vast"]
    record.check("no `missing from vast` ending", not missing, missing[:2])
    unknown = [e.line for e in events if e.kind == "unknown_status"]
    record.check("no unknown vast status", not unknown, unknown[:2])
    record.check("rent lines", any(e.kind == "rented" and e.fields["node_type"] in ("gpu-a", "gpu-b") for e in events), "")


def test_each_worker_has_the_documented_limits_and_no_secret_in_its_environment(record, lifecycle, session_env, hold):
    nodes = lifecycle.node_facts(session_env, record.dir)  # raises unless the job SUCCEEDED
    record.evidence("node_facts.json", json.dumps(nodes, indent=1))
    record.check("node_facts job SUCCEEDED on 4 workers", len(nodes) == 4, len(nodes))
    for n in nodes:
        cid = n["container_id"]
        record.check(f"{cid}: uid 1000, Ray 2.61.0", n["uid"] == 1000 and n["ray_version"] == "2.61.0", (n["uid"], n["ray_version"]))
        record.check(f"{cid}: no CONTAINER_API_KEY or RAYVAST_JOIN_TOKEN in os.environ",
             not n["CONTAINER_API_KEY_in_environ"] and not n["RAYVAST_JOIN_TOKEN_in_environ"], "")
        record.check(f"{cid}: PID 1 is the bootstrap (GPU image ENTRYPOINT kept)", n["pid1_is_bootstrap"], "")
        record.check(f"{cid}: /tmp/rayvast 700, files 600 or 644 for certs", n["rayvast_dir_mode"] == "0o700" and
             all(m == "0o600" for f, m in n["rayvast_file_modes"].items() if f in ("node.key", "token")), n["rayvast_file_modes"])
        record.check(f"{cid}: CapBnd without NET_RAW and NET_ADMIN", not n["cap_net_raw_bnd"] and not n["cap_net_admin_bnd"], "")
        quota = host_facts(n)["quota"]  # cores; the job gives the raw cgroup files
        record.data(f"host_{cid}", {k: n.get(k) for k in ("pids.max", "cgroup", "cpu_quota", "affinity", "ray_cpus", "ports", "ray_env",
                                                          "worker_threads", "cpu_count")})
        declared = lifecycle.config["available_node_types"][n["node_type"]]["resources"]["CPU"]
        cores = n["affinity"] if quota is None else min(n["affinity"], quota)
        record.check(f"{cid}: Ray CPUs = the declared CPU, the cores (affinity, quota) at least 90% of it",
             n["ray_cpus"] == declared and cores >= 0.9 * declared, (n["ray_cpus"], declared, n["affinity"], quota))
        ports, soft_limit = expected_limits(n)
        record.check(f"{cid}: worker ports of the bootstrap formula (pids.max {n.get('pids.max')})", n.get("ports") == ports,
             (n.get("ports"), ports))
        env = n.get("ray_env") or {}
        record.check(f"{cid}: soft limit of the bootstrap formula, grpc 4, startup 8",
             env.get("RAY_num_workers_soft_limit") == str(soft_limit) and
             env.get("RAY_num_grpc_internal_threads") == "4" and env.get("RAY_worker_maximum_startup_concurrency") == "8", env)
        record.check(f"{cid}: GPU device nodes = 1", n["gpu_device_nodes"] == 1 and n["ray_gpus"] == 1, (n["gpu_device_nodes"], n["ray_gpus"]))
    for i in lifecycle.instances():
        text = lifecycle.container_log(i["id"])
        start = re.search(r"bootstrap: limits: pids\.max \S+ \(cgroup v[12]\), cpus \d+, processes at once \d+, worker ports \d+, "
                          r"soft limit \d+, grpc threads 4, startup concurrency 8", text)
        record.evidence(f"container_{i['id']}.log", text)
        record.check(f"{i['id']}: the start line in the container log", start is not None, start.group(0) if start else "")
        checks = re.search(r"bootstrap: host checks: (\{.*\})", text)
        record.check(f"{i['id']}: host checks all True", checks is not None and all(
            f"'{k}': True" in checks.group(1) for k in ("egress_ip_ok", "no_net_raw_admin", "own_netns", "shm_empty")),
             checks.group(1)[:200] if checks else "")


def test_network_battery_and_no_token_on_the_wire(record, lifecycle, session_env, hold):
    nodes = lifecycle.node_facts(session_env, record.dir)
    for n in nodes:
        cid = n["container_id"]
        record.check(f"{cid}: agent port answers 401 without the token", n["agent_http_no_token"] == 401, n["agent_http_no_token"])
        record.check(f"{cid}: runtime-env port answers 401 without the token", n["runtime_env_no_token"] == 401, n["runtime_env_no_token"])
        for port in ("dashboard_agent_listen_port", "runtime_env_agent_port"):
            # Ray's agent on 127.0.0.1, and the relay of the bootstrap on the interface
            listen = n["listen"].get(port) or []
            record.check(f"{cid}: {port} listens on 127.0.0.1 and on the private IP", len(listen) == 2 and "127.0.0.1" in listen and
                         "0.0.0.0" not in listen, listen)
            url = f"http://{n['ip']}:{n['agent_ports'].get(port)}/"
            code = subprocess.run(["curl", "-s", "-m", "15", "-o", "/dev/null", "-w", "%{http_code}", url], capture_output=True, text=True,
                                  timeout=30, check=False).stdout
            record.check(f"{cid}: {port} gives a stranger no HTTP answer", code == "000", code)
    ips = sorted({n["ip"] for n in nodes})
    secrets_dir = f"/home/ubuntu/ray-vast-{lifecycle.name}/secrets"
    lifecycle.ssh("sudo rm -f /tmp/rv_cap.pcap; (sudo timeout 600 tcpdump -i ens5 -w /tmp/rv_cap.pcap not port 22 >/dev/null 2>&1 &)")
    battery = lifecycle.job(session_env, ["python", "network_battery.py", ips[0], ips[1]], record.dir, name="battery",
                            working_dir=workdir(JOBS / "network_battery.py"), timeout=1800)
    ray = [str(BIN / "ray")]
    # The head has 0 CPUs, and the hold job has all the GPUs: a driver that needs 1 CPU runs on a worker.
    on_worker = subprocess.run([*ray, "job", "submit", "--entrypoint-num-cpus", "1", "--", "nvidia-smi", "-L"], env=session_env,
                               capture_output=True, text=True, timeout=600, check=False)
    envs = lifecycle.job(session_env, ["python", "runtime_envs.py"], record.dir, name="runtime_envs", timeout=300,
                         working_dir=workdir(JOBS / "runtime_envs.py"), runtime_env={"env_vars": {"RV_LISTED": "1"}}, prefix="RUNTIME_ENVS_JSON")
    lifecycle.ssh("sudo pkill -INT tcpdump; sleep 3", check=False)
    record.evidence("job_on_a_worker.txt", on_worker.stdout + on_worker.stderr)
    record.check("`ray job submit --entrypoint-num-cpus 1` shows the log of a driver on a worker", on_worker.returncode == 0 and
                 "\nGPU 0: " in on_worker.stdout, on_worker.stdout[-300:])
    record.check("the dashboard reads the runtime envs of the workers", (envs.data or {}).get("on_workers", 0) >= 1, envs.data)
    hits = lifecycle.ssh(f"sudo grep -c -a -F -f {secrets_dir}/token /tmp/rv_cap.pcap; ls -l /tmp/rv_cap.pcap", check=False)
    lifecycle.ssh("sudo rm -f /tmp/rv_cap.pcap", check=False)
    record.evidence("token_in_capture.txt", hits)
    data = (battery.lines("BATTERY_JSON") or [{}])[-1]
    record.data("battery", {k: v for k, v in data.items() if k.startswith("step")})
    record.check("battery ran (actor RTT, pip, 50 MB both ways, worker to worker)", battery.status == "SUCCEEDED" and all(
        f"step{i}" in " ".join(data) for i in (1, 2, 3, 4)), battery.status)
    record.check("no token bytes on the head's public interface", hits.strip().splitlines()[0] == "0" if hits.strip() else False, hits[:80])
    statuses = []
    for n in nodes:  # `provider.metrics` is off: Ray's metrics port needs the token
        url = f"http://{n['ip']}:{n['agent_ports'].get('metrics_export_port')}/metrics"
        statuses.append(subprocess.run(["curl", "-s", "-m", "15", "-o", "/dev/null", "-w", "%{http_code}", url], capture_output=True, text=True,
                                       timeout=30, check=False).stdout)
    record.check("the metrics port answers 401 without the token", set(statuses) == {"401"}, statuses)


def test_monitor_log_has_the_lines_that_the_troubleshooting_guide_names(record, lifecycle, hold):
    w = lifecycle.window(from_start=True)
    lines = w.lines()
    record.evidence("monitor.log", "\n".join(lines))
    events = w.events(lines=lines)
    for name, kind in (("rent", "rented"), ("enrolled", "enrolled"), ("ending", "ending")):
        record.check(f"monitor.log has the {name} line", any(e.kind == kind for e in events), "")
    legacy = [e.line for e in events if e.kind == "legacy_field"]
    record.data("legacy_field_lines", len(legacy))
    record.check("the `Dropping the empty legacy field` lines are not errors", all("ERROR" not in x for x in legacy), legacy[:1])
    done = lifecycle.cli("attach", lifecycle.yaml, input='sudo docker exec ray-vast-head grep "process limit" '
                         '/tmp/ray/session_latest/logs/monitor.log; echo GREP_EXIT $?\nexit\n', timeout=180)
    record.evidence("grep_process_limit.txt", done.stdout + done.stderr)
    record.check("the documented grep runs through attach", re.search(r"GREP_EXIT [01]", done.stdout) is not None, done.stdout[-200:])


def test_signals_to_pid_1_then_sigterm_destroys_the_worker(record, lifecycle, session_env, hold):
    nodes = lifecycle.node_facts(session_env, record.dir)
    a = min(nodes, key=lambda n: n["container_id"])
    log = lifecycle.job(session_env, ["python", "signals.py", "signals", a["node_id"], "120"], record.dir, name="signals",
                        working_dir=workdir(JOBS / "signals.py"), timeout=900).log
    result = json.loads(next(line for line in log.splitlines() if line.startswith('{"orphan_parents"')))
    record.check("KILL, QUIT, USR1, USR2, CONT: same PID 1 after 120 s", result["pid1_same"], result["kill"])
    record.check("0 zombies of PID 1", result["zombies_of_pid1_end"] == 0, result["zombies_of_pid1_end"])
    w = lifecycle.window()
    log = lifecycle.job(session_env, ["python", "signals.py", "sigterm", a["node_id"]], record.dir, name="sigterm",
                        working_dir=workdir(JOBS / "signals.py"), timeout=300).log
    t0 = json.loads(next(x for x in log.splitlines() if '"t0"' in x))["t0"]
    # t0 is before the driver (on the head) schedules the signal task; the task prints the time of the signal (worker clock).
    sent = next((json.loads(x)["utc"] for x in log.splitlines() if x.startswith('{"sigterm": "sent"')), None)
    record.data("signal_after_t0_s", sent and round(sent - t0, 2))
    waited = wait_until(w.vast_now, t0 + 120 - time.time(), done=lambda seen: int(a["container_id"]) not in {i["id"] for i in seen},
                        poll_s=2)
    gone = time.time() if waited else None
    lines = w.lines()
    report = next((e.t for e in w.events("destroy_request", instances=[a["container_id"]], lines=lines) if "SIGTERM" in e.reason), None)
    record.evidence("monitor_slice.log", "\n".join(lines))
    # A TERM to PID 1: "report, then destroy", with no stated time. Pass: the head logs the report, vast lists
    # the instance as gone within 60 s (a safety bound: a live instance costs money), Ray marks the node DEAD (safety
    # bound 300 s). The times are measurements (data), not pass criteria. `report_after_signal_s` mixes the worker and
    # head clocks.
    record.data("report_after_signal_s", report and sent and round(report - sent, 2))
    record.data("gone_after_t0_s", gone and round(gone - t0, 1))
    record.check("TERM: the head logs the report `asks to be destroyed: 'received SIGTERM'`", report is not None, "")
    record.check("TERM: gone from vast within 60 s (safety bound)", gone is not None and gone - t0 <= 60, gone and round(gone - t0, 1))
    waited = wait_until(lambda: lifecycle.head_exec(f"ray list nodes --filter node_id={a['node_id']} --format json", check=False),
                        t0 + 300 - time.time(), done=lambda state: '"DEAD"' in state, poll_s=5)
    dead = time.time() if waited else None
    record.data("dead_after_t0_s", dead and round(dead - t0, 1))
    record.check("Ray marks the node DEAD (safety bound 300 s)", dead is not None, dead and round(dead - t0, 1))
    joined = wait_until(lambda: lifecycle.node_facts(session_env, record.dir, name="node_facts_after", check=False), 1200,
                        done=lambda after: len(after) == 4 and a["container_id"] not in {n["container_id"] for n in after}, poll_s=30)
    record.check("a replacement joins", joined.ok, (len(joined.seen or []), joined.error))


def test_head_loss_makes_every_instance_destroy_itself_then_down_without_a_vast_key(record, lifecycle, session_env, hold):
    """Stop the hold, wait for 0 workers, ask for 4 again; when one worker is enrolled and another instance still loads,
    stop the head container. Every instance must destroy itself; then `down` without a vast key."""
    if lifecycle.kept:
        pytest.skip("--keep-cluster: the cluster stays")
    hold.stop()
    idle = wait_until(lifecycle.instances, 900, done=lambda seen: not seen, poll_s=15)
    record.require("0 workers before the second hold (within 900 s)", idle.ok, [i["id"] for i in idle.seen or []] or idle.error)
    w = lifecycle.window()
    lifecycle.job(session_env, ["python", "hold.py", "4"], record.dir, name="hold_again", working_dir=workdir(JOBS / "hold.py"), wait=False)

    def enrolled_and_loading():  # (the enrolled instances, the pending candidates that are not enrolled)
        enrolled = {e.instance for e in w.events("enrolled")}
        return enrolled, [i for i in w.vast_now() if i["id"] not in enrolled and i.get("actual_status") in PENDING_STATUSES - {"running"}]

    ready = wait_until(enrolled_and_loading, 1800, done=lambda seen: seen[0] and seen[1], poll_s=5)
    t_stop = None
    if ready:
        lifecycle.ssh("sudo docker stop ray-vast-head")
        t_stop = time.time()
    record.require("head stopped with a worker enrolled and a candidate loading", t_stop is not None, ready.error or "")
    enrolled, listed = ready.seen[0], {i["id"] for i in w.vast_now()}
    at_stop = {"workers": sorted(listed & enrolled), "others": sorted(listed - enrolled)}
    record.data("at_stop", at_stop)
    empty = wait_until(w.vast_now, t_stop + 30 * 60 - time.time(), done=lambda seen: not seen, poll_s=10)
    record.check("vast lists no instance of the cluster within 30 min of the head stop", empty.ok,
                 [i["id"] for i in empty.seen or []] or empty.error)
    seen = w.vast_seen()  # the time of each instance's `gone`: the first sample (the poller's or the wait's) without it
    gone_at = {iid: round(seen[iid][-1][0] - t_stop) for iid in at_stop["workers"] + at_stop["others"]
               if seen.get(iid) and seen[iid][-1][1] == "gone"}
    record.data("gone_s_after_head_stop", gone_at)
    # Workers: no heartbeat success for 300 s (one each 30 s), and Ray exits 60 s after the GCS is lost: at most 330 s,
    # plus 30 s for vast's list and this loop. Candidates: 10 min of failed downloads or no enrollment within 10 min,
    # after a pull that the dead provider no longer limits: 30 min.
    for iid in at_stop["workers"]:
        record.check(f"worker {iid} destroys itself within 360 s", gone_at.get(iid, 10**6) <= 360, gone_at.get(iid))
    for iid in at_stop["others"]:
        record.check(f"candidate {iid} is gone within 30 min (10 min after its pull)", gone_at.get(iid, 10**6) <= 30 * 60, gone_at.get(iid))
    done = lifecycle.down(env={"VAST_API_KEY": ""})  # exit 1, so the group teardown runs `down` again, with the key (liverun.end_cluster)
    record.evidence("down_without_vast_key.txt", done.stdout + done.stderr)
    record.check("down without a vast key: the warning, exit 1", done.returncode == 1 and "warning: no vast key" in done.stdout
                 and "left: vast instances (not checked)" in done.stdout, done.stdout[-300:])
