"""The logic of the live suite (`tests/live/`): result records, the run summary, spend, the process-limit verdict, safety
names, the secret scan, and the cluster lifetime. No cloud call: fakes stand in for `up`, `down` and vast."""
import json
import re
import sys
from pathlib import Path

import boto3
import pytest
from moto import mock_aws

LIVE = Path(__file__).resolve().parent / "live"
sys.path.insert(0, str(LIVE))  # the live suite imports its modules by their own names, as its conftest does
import cluster
import libraries_setup
import livepoller
import liverecords
import liverun
import liveschedule
import pairs
import sharedip
from fakes.provider_env import offer


def _result(root, scenario, outcome, checks=(), message=""):
    record = liverecords.Recorder(root, scenario, fixture="none")
    for name, ok, detail in checks:
        record.check(name, ok, detail)
    record.finish(outcome, message)


def test_the_summary_has_one_row_for_each_record_and_a_failed_check_is_never_a_pass(tmp_path):
    _result(tmp_path, "shim", "passed", [("up was stopped", True, "Traceback\n  File x | y\nKeyboardInterrupt\n")])
    _result(tmp_path, "fake_ip", "passed", [("node alive", False, "")])
    _result(tmp_path, "config", "failed", message="AssertionError: exit 0")
    _result(tmp_path, "monitor_log[a.running]", "passed", [("ok", True, "")])  # not an earlier run (`.run<n>`)
    rows = {line.split(" | ")[0]: line for line in liverecords.summary_table(tmp_path).splitlines()[2:]}
    assert {name: row.split(" | ")[1] for name, row in rows.items()} == {
        "| shim": "PASS", "| fake_ip": "FAIL", "| config": "FAIL", "| monitor_log[a.running]": "PASS"}
    assert "up was stopped: Traceback File x / y KeyboardInterrupt" in rows["| shim"]  # one row: no line break, no pipe
    assert "node alive" in rows["| fake_ip"] and "AssertionError: exit 0" in rows["| config"]


def test_a_second_run_of_a_scenario_keeps_the_earlier_records_and_the_summary_shows_the_last(tmp_path):
    for outcome in ("failed", "failed", "passed"):
        record = liverecords.Recorder(tmp_path, "head_exposure", fixture="aws_only")
        record.evidence("log.txt", outcome)
        record.finish(outcome, "")
    assert (tmp_path / "head_exposure.run1" / "result.json").exists() and (tmp_path / "head_exposure.run2" / "log.txt").read_text() == "failed"
    [row] = liverecords.summary_table(tmp_path).splitlines()[2:]
    assert row.startswith("| head_exposure | PASS |")


def test_spend_adds_back_the_auto_top_ups_inside_the_window_only():
    invoices = [{"type": "payment", "timestamp": 50.0, "amount": -10.0},   # before the group
                {"type": "payment", "timestamp": 150.0, "amount": -10.0},  # an auto top-up during the group
                {"type": "charge", "timestamp": 160.0, "amount": 3.0}]
    # credit 5.50 -> (spend 2.00, top-up +10) -> 13.50
    assert liverecords.vast_spend({"t": 100.0, "credit": 5.50}, {"t": 200.0, "credit": 13.50}, invoices) == {
        "spend": 2.0, "top_ups": 10.0, "credit_before": 5.5, "credit_after": 13.5}


@pytest.mark.parametrize("name", ["ray-vast-rvtest-lib-big-a-keep", "ray-vast-rvtest-20261016-0a1b", "ray-vast-livetest-20261016",
                                  "ray-vast-livetest-20261016-s3-big-a"])
def test_the_suite_may_delete_its_own_resources(name):
    liverun.assert_ours(name)


@pytest.mark.parametrize("name", ["ray-vast-dev", "ray-vast-devbox", "ray-vast-dev-sg", "my-box",
                                  "ray-vast-head-boundary", "ray-vast-user", "ray-vast-livetest-20261016-admin", ""])
def test_the_suite_refuses_to_delete_anything_else(name):
    with pytest.raises(liverun.NotOurs):
        liverun.assert_ours(name)


def test_the_secret_scan_names_each_file_with_a_secret_value_or_pattern_and_never_the_text(tmp_path):
    (tmp_path / "sub").mkdir()
    (tmp_path / "clean.log").write_text("enrolled instance 1 as slot slot-1-abc\nCONTAINER_API_KEY in environ: False\n")
    (tmp_path / "token.log").write_text("x" * 10 + "c0ffee" * 8)
    (tmp_path / "sub" / "key.pem").write_text("-----BEGIN OPENSSH PRIVATE KEY-----\n")
    (tmp_path / "bearer.txt").write_text("Authorization: Bearer abc123\n")
    (tmp_path / "env.txt").write_text("CONTAINER_API_KEY=deadbeef\n")
    (tmp_path / "api.json").write_text('{"instance_api_key": "zz9"}')

    (tmp_path / "submit.txt").write_text('runtime env: {"env_vars": {"AWS_ACCESS_KEY_ID": "AKIA' + 'EXAMPLEKEYID0001"}}\n')
    (tmp_path / "session.txt").write_text("key ASIA" + "EXAMPLEKEYID0002 expired\n")
    (tmp_path / "redacted.txt").write_text('{"AWS_ACCESS_KEY_ID": "<redacted>"} AKIA-not-a-key AKIAshort\n')

    found = liverecords.scan_secrets(tmp_path, ["c0ffee" * 8, "", "  "])
    assert sorted(p.relative_to(tmp_path).as_posix() for p in found) == [
        "api.json", "bearer.txt", "env.txt", "session.txt", "sub/key.pem", "submit.txt", "token.log"]


INNER = '''
import os, sys, time, pytest
import liverun
liverun.sigterm_as_interrupt()
MARK = os.environ["MARK_DIR"]

def up():
    open(os.path.join(MARK, "up"), "w").close()
    if os.environ.get("UP_FAILS"):
        raise RuntimeError("up failed half way")
    return "cluster"

def down():
    open(os.path.join(MARK, "down"), "w").close()

@pytest.fixture(scope="session")
def cluster():
    yield from liverun.lifetime(up, down)

def test_one(cluster):
    open(os.path.join(MARK, "started"), "w").close()
    if os.environ.get("INTERRUPT"):
        raise KeyboardInterrupt
    if os.environ.get("WAIT"):
        time.sleep(60)
'''


def _inner_run(tmp_path, wait=False, **env):
    import os
    import signal
    import subprocess
    import sys
    import time
    (tmp_path / "test_inner.py").write_text(INNER)
    live_dir = str(LIVE)
    run_env = {**os.environ, "PYTHONPATH": live_dir, "MARK_DIR": str(tmp_path), **env}
    proc = subprocess.Popen([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "-o", "addopts=", str(tmp_path / "test_inner.py")],
                            cwd=tmp_path, env=run_env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, start_new_session=True)
    if wait:
        for _ in range(300):
            if (tmp_path / "started").exists():
                break
            time.sleep(0.1)
        proc.send_signal(signal.SIGTERM)
    try:
        out = proc.communicate(timeout=120)[0]
    finally:
        if proc.poll() is None:
            os.killpg(proc.pid, signal.SIGKILL)
    return proc.returncode, out


@pytest.mark.slow
@pytest.mark.parametrize("env", [{"UP_FAILS": "1"}, {"INTERRUPT": "1"}], ids=["up fails", "Ctrl-C in a test"])
def test_down_runs_once_the_cluster_was_asked_for_also_when_up_fails_or_a_test_is_interrupted(tmp_path, env):
    _, out = _inner_run(tmp_path, **env)
    assert (tmp_path / "up").exists() and (tmp_path / "down").exists(), out


@pytest.mark.slow
def test_sigterm_during_a_test_still_runs_down(tmp_path):
    _, out = _inner_run(tmp_path, wait=True, WAIT="1")
    assert (tmp_path / "started").exists() and (tmp_path / "down").exists(), out


def test_a_cluster_shape_sets_the_workers_of_every_worker_type_and_can_add_to_an_offer_query():
    config = {"max_workers": 5, "head_node_type": "head", "available_node_types": {
        "head": {"resources": {"CPU": 0}, "node_config": {"region": "us-west-2"}},
        "big-a": {"min_workers": 0, "max_workers": 1, "node_config": {"disk_gb": 60, "offer_query": {"verified": {"eq": True}}}},
        "gpu": {"min_workers": 0, "max_workers": 2, "node_config": {"disk_gb": 60, "offer_query": {"gpu_ram": {"gte": 8000}}}}}}
    shaped = cluster.shaped_config(config, {"gpu": 2}, query={"gpu": {"machine_id": {"in": [77, 78]}}})
    types = shaped["available_node_types"]
    assert (types["gpu"]["min_workers"], types["gpu"]["max_workers"]) == (2, 2)
    assert (types["big-a"]["min_workers"], types["big-a"]["max_workers"]) == (0, 0)
    assert types["head"] == {"resources": {"CPU": 0}, "node_config": {"region": "us-west-2"}}
    assert shaped["max_workers"] == 2
    assert types["gpu"]["node_config"]["offer_query"] == {"gpu_ram": {"gte": 8000}, "machine_id": {"in": [77, 78]}}
    assert types["big-a"]["node_config"]["offer_query"] == {"verified": {"eq": True}}
    gpu = config["available_node_types"]["gpu"]  # the input is not changed
    assert gpu["min_workers"] == 0 and gpu["node_config"]["offer_query"] == {"gpu_ram": {"gte": 8000}}


DOC = """# Ray Core

## Run it

```python
print("not this one")
```

## Settings

```python
@ray.remote(num_cpus=2.4)          # CPU / N
def child(i):
    ...

pool = [Runner.remote() for _ in range(5)]   # N // 2
```

```python
CPUS = max(n["Resources"]["CPU"] for n in ray.nodes())
```

## Why
"""


def test_a_doc_snippet_is_the_python_block_of_its_section_with_each_substitution_applied_once():
    code = libraries_setup.doc_snippet(DOC, "## Settings", 0, [("num_cpus=2.4", "num_cpus=4.8"), ("range(5)", "range(3)")])
    assert code == ('@ray.remote(num_cpus=4.8)          # CPU / N\ndef child(i):\n    ...\n\n'
                    'pool = [Runner.remote() for _ in range(3)]   # N // 2\n')
    assert libraries_setup.doc_snippet(DOC, "## Settings", 1, []) == 'CPUS = max(n["Resources"]["CPU"] for n in ray.nodes())\n'


@pytest.mark.parametrize("old", ["num_cpus=9", "\n"])
def test_a_substitution_that_is_not_in_the_snippet_exactly_once_is_an_error(old):
    with pytest.raises(ValueError, match="exactly once"):
        libraries_setup.doc_snippet(DOC, "## Settings", 0, [(old, "x")])


@pytest.mark.parametrize("probe, facts", [
    ({"pids.max": "3840", "cgroup": "v2", "ray_cpus": 16.0, "cpu_quota": {"cpu.max": "1536000 100000"}},
     {"pids_max": 3840, "cgroup": "v2", "cpus": 16, "quota": 15.36}),
    ({"pids.max": "max", "cgroup": "v2", "ray_cpus": 4.0, "cpu_quota": {"cpu.max": "max 100000"}},
     {"pids_max": None, "cgroup": "v2", "cpus": 4, "quota": None}),
    ({"cgroup": "v1", "ray_cpus": 16.0, "cpu_quota": {"cpu.cfs_quota_us": "4608000", "cpu.cfs_period_us": "100000"}},
     {"pids_max": None, "cgroup": "v1", "cpus": 16, "quota": 46.08}),
    ({"cgroup": "v1", "ray_cpus": 16.0, "cpu_quota": {"cpu.cfs_quota_us": "-1", "cpu.cfs_period_us": "100000"}},
     {"pids_max": None, "cgroup": "v1", "cpus": 16, "quota": None}),
])
def test_the_host_facts_of_a_node_facts_row(probe, facts):
    assert libraries_setup.host_facts({**probe, "machine_id": 32816}) == {**facts, "machine_id": 32816}


@pytest.mark.parametrize("fixtures, host, group", [
    (["record", "aws_only", "tmp_path"], None, "aws_only"),
    (["record", "new_cluster", "tmp_path", "exclusive_account"], None, "exclusive_account"),
    (["record", "lifecycle", "session_env"], None, "lifecycle"),
    (["record", "restricted_user"], None, "lifecycle"),        # one restricted IAM user for each run
    (["record", "libraries", "env", "s3"], "gpu2", "libraries-gpu2"),
    (["record", "release"], None, "release"),
    (["record", "new_cluster", "tmp_path"], None, None),
])
def test_each_cluster_and_the_exclusive_account_need_get_one_xdist_group(fixtures, host, group):
    assert liveschedule.xdist_group(fixtures, host) == group


@pytest.mark.parametrize("fixtures", [
    ["record", "aws_only", "exclusive_account"],   # it would wait for itself: its cluster `up` waits for it
    ["record", "aws_only", "restricted_user"],
])
def test_a_test_with_two_groups_is_an_error(fixtures):
    with pytest.raises(ValueError, match="two xdist groups"):
        liveschedule.xdist_group(fixtures, None)


def test_the_wait_for_tests_returns_once_each_has_ended_and_names_the_missing_ones_at_its_deadline(tmp_path):
    run = liverun.Run(tmp_path / "results", "run1")
    other = liverun.Run(tmp_path / "results", "run1")  # another process of the same run
    run.wait_ended([], timeout_s=0)
    other.mark_ended("first")
    with pytest.raises(TimeoutError, match=r"did not end in 0.2 s: second$"):
        run.wait_ended(["first", "second"], timeout_s=0.2, poll_s=0.05)
    other.mark_ended("second[gpu]")
    other.mark_ended("second")
    run.wait_ended(["first", "second", "second[gpu]"], timeout_s=0)


def _opened(run, name, kept, region="us-west-2"):
    from types import SimpleNamespace
    run.register(SimpleNamespace(name=name, region=region, kept=kept, yaml=f"/r/{name}.yaml", home=f"/h/{name}", secrets=[]))


def _ended(run, name, problems, kept=False):
    (run.dir / "ended").mkdir(parents=True, exist_ok=True)
    (run.dir / "ended" / f"{name}.json").write_text(json.dumps({"name": name, "kept": kept, "problems": problems}))


def test_the_end_of_a_run_does_only_the_run_wide_guards_and_sums_up_the_problems_of_each_ended_cluster(tmp_path):
    run = liverun.Run(tmp_path, "run1")
    _opened(run, "rvtest-aws-1a2b", kept=False)
    _opened(run, "gpu-24gb", kept=False)
    _opened(run, "rvtest-life-keep", kept=True, region="us-east-2")
    _ended(run, "rvtest-aws-1a2b", ["AWS left: volume vol-1"])
    _ended(run, "gpu-24gb", [])
    _ended(run, "rvtest-life-keep", [], kept=True)
    (run.dir / "scan_gw1.txt").write_text("denials/denials.txt\n")  # a record that no cluster owns
    swept, checked = [], []

    def sweep(labels, prefixes=()):
        swept.append((labels, prefixes))
        return ["0 left"]

    def account_check(regions, skip):
        checked.append((regions, skip))
        return ["security group sg-9 (ray-vast-rvtest-old-0000-head)"]

    problems, kept = liverun.end_of_run(run.dir, "ray-vast-test-20261016", sweep, account_check)
    assert swept == [([], ["ray-vast-test-20261016"])]                 # each ended cluster had its own sweep
    assert checked == [(["us-east-2", "us-west-2"], ["rvtest-life-keep"])]
    assert problems == ["rvtest-aws-1a2b: AWS left: volume vol-1",
                        "AWS account check: security group sg-9 (ray-vast-rvtest-old-0000-head)",
                        "the secret scan found 1 file(s): denials/denials.txt"]
    assert len(kept) == 1 and "KEPT CLUSTER rvtest-life-keep" in kept[0] and "ray-vast down /r/rvtest-life-keep.yaml" in kept[0]


def test_a_cluster_that_joined_the_run_but_never_ended_is_a_problem_and_the_final_sweep_takes_its_label(tmp_path):
    run = liverun.Run(tmp_path, "run1")
    _opened(run, "rvtest-lib-big-a-1a2b", kept=False)  # its worker process died before the teardown
    _opened(run, "gpu-24gb", kept=False)  # not a suite name: a user's cluster can have this label, so never a label sweep

    def sweep(labels, prefixes=()):
        assert (labels, prefixes) == (["ray-vast:rvtest-lib-big-a-1a2b"], ["ray-vast-test-20261016"])
        raise RuntimeError("vast is down")

    def account_check(regions, skip):
        raise RuntimeError("aws is down")

    problems, kept = liverun.end_of_run(run.dir, "ray-vast-test-20261016", sweep, account_check)
    assert problems == ["vast sweep failed: RuntimeError: vast is down",
                        "AWS account check: failed: RuntimeError: aws is down",
                        "gpu-24gb joined the run but did not end: run HOME=/h/gpu-24gb ray-vast down /r/gpu-24gb.yaml",
                        ("rvtest-lib-big-a-1a2b joined the run but did not end: run HOME=/h/rvtest-lib-big-a-1a2b ray-vast down "
                         "/r/rvtest-lib-big-a-1a2b.yaml")]
    assert kept == []


def test_the_vast_spend_of_one_cluster_comes_from_its_timeline_and_a_failed_sample_keeps_the_last_known_instances():
    rows = [{"t": 0.0, "instances": [{"id": 1, "dph_total": 0.36}, {"id": 2, "dph_total": 0.36}]},
            {"t": 1800.0, "error": "ConnectionError"},                  # still 2 instances
            {"t": 3600.0, "instances": [{"id": 1, "dph_total": 0.36}]},
            {"t": 7200.0, "instances": []}]
    assert liverecords.timeline_spend(rows) == 0.72 + 0.36
    assert liverecords.timeline_spend([]) == 0.0


def test_the_run_identity_is_set_by_the_first_process_and_every_later_process_of_the_run_inherits_it(tmp_path):
    environ = {}
    first = liverun.Run.of_process(environ, tmp_path / "results", "120000-11")
    worker = liverun.Run.of_process(dict(environ), tmp_path / "other", "120005-12")  # an xdist worker: the controller's env
    assert first.dir == worker.dir == tmp_path / "results" / "_session" / "runs" / "120000-11"
    assert first.results == worker.results == tmp_path / "results"


def _cluster_module(monkeypatch):
    """tests/live/cluster.py, imported fresh, with a fake vast key."""
    import sys
    monkeypatch.syspath_prepend(str(LIVE))
    monkeypatch.setenv("VAST_API_KEY", "fake-key")
    sys.modules.pop("cluster", None)
    import cluster
    return cluster


def test_a_cluster_joins_its_run_when_it_is_made_and_its_commands_get_its_aws_profile(tmp_path, monkeypatch):
    """The CLI has no --profile: the profile of the cluster (the admin or the restricted user) goes in AWS_PROFILE."""
    monkeypatch.setenv("AWS_PROFILE", "someone-else")
    run = liverun.Run(tmp_path / "results", "run1")
    config = {"cluster_name": "rvtest-intb-1a2b", "head_node_type": "head",
              "available_node_types": {"head": {"node_config": {"region": "us-west-2"}}}}
    make = _cluster_module(monkeypatch).Cluster
    made = make(run, config, tmp_path / "out", tmp_path / "home", kept=True, profile="ray-vast-livetest")
    [opened] = (run.dir / "opened").glob("*.json")
    assert json.loads(opened.read_text()) == {"name": "rvtest-intb-1a2b", "region": "us-west-2", "kept": True,
                                              "yaml": str(made.yaml), "home": str(tmp_path / "home")}
    assert made.env["AWS_PROFILE"] == "ray-vast-livetest"
    with pytest.raises(liverun.NotOurs):  # the suite ends its clusters, so it makes only clusters with a suite name
        make(run, {**config, "cluster_name": "gpu-24gb"}, tmp_path / "out2", tmp_path / "home")


class _FakeVast:
    """The vast account at the seam of cluster.vast(): its instances; a destroy removes one."""

    def __init__(self, labels):
        self.instances = [{"id": n, "label": text} for n, text in enumerate(labels, 1)]
        self.destroyed = []

    def list_instances(self):
        return list(self.instances)

    def destroy_instance(self, instance_id):
        self.destroyed.append(instance_id)
        self.instances = [i for i in self.instances if i["id"] != instance_id]


def test_the_aws_checks_name_each_resource_that_a_cluster_left_and_no_resource_of_another_cluster(monkeypatch):
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
        monkeypatch.setenv(name, "testing")
    module = _cluster_module(monkeypatch)
    monkeypatch.setattr(module, "VOLUME_GONE_S", 0)  # no wait for a volume that goes by itself
    with mock_aws():
        ec2, iam = boto3.client("ec2", region_name="us-east-2"), boto3.client("iam")
        for cluster_name in ("rvtest-aws-1a2b", "rvtest-life-keep", "mine"):
            name, tags = f"ray-vast-{cluster_name}", [{"Key": "ray-vast-cluster", "Value": cluster_name}]
            ec2.create_security_group(GroupName=f"{name}-head", Description="x")
            ec2.create_key_pair(KeyName=name)
            ec2.create_volume(AvailabilityZone="us-east-2a", Size=1, TagSpecifications=[{"ResourceType": "volume", "Tags": tags}])
            ec2.run_instances(ImageId="ami-12345678", MinCount=1, MaxCount=1, TagSpecifications=[
                {"ResourceType": "instance", "Tags": [*tags, {"Key": "Name", "Value": f"{name}-head"}]}])
            iam.create_role(RoleName=name, AssumeRolePolicyDocument="{}")
            iam.create_instance_profile(InstanceProfileName=name)

        def kinds(left):
            return sorted(re.match(r"EC2 instance|security group|volume|key pair|role|instance profile", x).group() for x in left)
        every_kind = sorted(["EC2 instance", "security group", "volume", "key pair", "role", "instance profile"])
        assert kinds(module.aws_leftovers("rvtest-aws-1a2b", "us-east-2", profile=None)) == every_kind
        left = module.aws_account_leftovers(["us-east-2"], ["rvtest-life-keep"], profile=None)
        assert kinds(left) == every_kind and all("rvtest-aws-1a2b" in x for x in left)


def _vast_account(monkeypatch, labels):
    cluster = _cluster_module(monkeypatch)
    account = _FakeVast(labels)
    monkeypatch.setattr(cluster, "vast", lambda: account)
    monkeypatch.setattr(cluster.time, "sleep", lambda s: None)
    return cluster, account


def test_the_sweep_destroys_only_the_exact_labels_and_takes_a_prefix_only_for_the_suite_test_label(monkeypatch):
    cluster, account = _vast_account(monkeypatch, ["ray-vast-test-20261017", "ray-vast-test-20261017-b", "my-ray-vast-test-20261017",
                                                   "ray-vast:rvtest-life-1a2b", "ray-vast:rvtest-life-1a2b-old", "ray-vast:gpu-24gb", None])
    lines = cluster.sweep_label(["ray-vast:rvtest-life-1a2b"], prefixes=["ray-vast-test-20261017"])
    assert account.destroyed == [1, 2, 4] and "destroyed 4 (ray-vast:rvtest-life-1a2b)" in lines and lines[-1].endswith(" 0 left")
    for prefix in ("ray-vast:", "ray-vast:gpu-24gb", "ray-vast-test-", ""):
        with pytest.raises(ValueError, match="test label"):
            cluster.sweep_label([], prefixes=[prefix])
    assert account.destroyed == [1, 2, 4]


def test_a_sweep_with_instance_ids_destroys_only_those_instances_of_the_label(monkeypatch):
    cluster, account = _vast_account(monkeypatch, ["ray-vast:gpu-24gb", "ray-vast:gpu-24gb", "ray-vast:gpu-24gb"])
    cluster.sweep_label(["ray-vast:gpu-24gb"], ids=[2])
    assert account.destroyed == [2]
    cluster.sweep_label(["ray-vast:gpu-24gb"], ids=[])
    assert account.destroyed == [2]


@pytest.mark.parametrize("vast_labels, key_pair, starts", [
    (["ray-vast:gpu-24gb"], None, False),                     # the user's own vast instance of a cluster gpu-24gb
    ([], "ray-vast-gpu-24gb", False),                         # the user's own AWS cluster ray-vast-gpu-24gb (us-east-2)
    (["ray-vast:gpu-24gb-mine", "ray-vast-test-20261017"], "ray-vast-gpu-24gb-mine", True),  # other names: it can start
])
def test_the_release_cluster_refuses_to_start_when_a_cluster_of_its_name_already_exists_and_destroys_nothing(
        tmp_path, monkeypatch, vast_labels, key_pair, starts):
    cluster, account = _vast_account(monkeypatch, vast_labels)
    (tmp_path / "aws_config").write_text(f"[profile {cluster.ADMIN_PROFILE}]\nregion = us-east-2\n")
    (tmp_path / "aws_credentials").write_text(f"[{cluster.ADMIN_PROFILE}]\naws_access_key_id = testing\n"
                                              "aws_secret_access_key = testing\n")
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "aws_config"))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "aws_credentials"))
    run = liverun.Run(tmp_path / "results", "run1")
    with mock_aws():
        if key_pair:
            boto3.client("ec2", region_name="us-east-2").create_key_pair(KeyName=key_pair)
        if starts:
            monkeypatch.setenv("AWS_PROFILE", cluster.ADMIN_PROFILE)
            made = cluster.ReleaseCluster(run, tmp_path / "out", tmp_path / "home", "us-east-2", "9.9.9")
            assert made.name == "gpu-24gb" and [p.name for p in (run.dir / "opened").glob("*.json")] == ["gpu-24gb.json"]
            # The tutorial's `.env` holds the keys; no key variable and no AWS profile file reaches the CLI.
            assert (made.work / ".env").read_text() == ("AWS_ACCESS_KEY_ID=testing\nAWS_SECRET_ACCESS_KEY=testing\n"
                                                        "VAST_API_KEY=fake-key\n")
            assert not {"AWS_PROFILE", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "VAST_API_KEY"} & set(made.env)
            assert not Path(made.env["AWS_CONFIG_FILE"]).exists() and not Path(made.env["AWS_SHARED_CREDENTIALS_FILE"]).exists()
            assert {"testing", "fake-key"} <= set(made.secrets)
        else:
            with pytest.raises(RuntimeError, match="gpu-24gb already exists"):
                cluster.ReleaseCluster(run, tmp_path / "out", tmp_path / "home", "us-east-2", "9.9.9")
            assert not (run.dir / "opened").exists()   # it never joined the run: no `down`, no sweep, no end
    assert account.destroyed == []


def test_the_spend_tables_list_each_cluster_group_and_each_run(tmp_path):
    def spend(path, **fields):
        path.mkdir(parents=True)
        (path / "spend.json").write_text(json.dumps(fields))
    spend(tmp_path / "_session" / "lifecycle", group="lifecycle", cluster="ray-vast-rvtest-lc-1a2b", vast_estimate=1.23456,
          hours=1.5, ec2_estimate=0.1248)
    spend(tmp_path / "_session" / "aws_only", group="aws_only", cluster="ray-vast-rvtest-aws-3c4d", vast_estimate=0.5,
          hours=0.4, ec2_estimate=0.033)
    spend(tmp_path / "_session" / "runs" / "101500-77", spend=3.2, top_ups=10.0, credit_before=5.5, credit_after=12.3)
    rows = [line for line in liverecords.spend_tables(tmp_path).splitlines() if "$" in line]
    assert rows == ["| aws_only | ray-vast-rvtest-aws-3c4d | $0.5000 | 0.4 h | $0.03 |",
                    "| lifecycle | ray-vast-rvtest-lc-1a2b | $1.2346 | 1.5 h | $0.12 |",
                    "| 101500-77 | $3.2000 | $10.00 |"]
    assert liverecords.spend_tables(tmp_path / "no_run") == ""


@pytest.mark.parametrize("probe, limits", [
    ({"pids.max": "1280", "ray_cpus": 16.0, "identity_ports": 64}, (14, 7)),    # (1280 - 400) // 60
    ({"pids.max": "11776", "ray_cpus": 46.0, "identity_ports": 20}, (14, 7)),   # 20 mapped identity ports: 14 worker ports
])
def test_the_expected_limits_of_a_node_facts_row_are_the_worker_ports_and_soft_limit_of_the_bootstrap(probe, limits):
    assert libraries_setup.expected_limits(probe) == limits


class _Report:
    def __init__(self, outcome, longrepr=None):
        self.failed, self.skipped, self.passed = outcome == "failed", outcome == "skipped", outcome == "passed"
        self.longrepr = longrepr


def test_a_test_without_a_call_report_is_not_recorded_as_passed():
    # Ctrl-C or SIGTERM during the test: pytest makes no call report, and the record must not say "passed".
    assert liverecords.outcome_of({"setup": _Report("passed")})[0] == "failed"
    assert liverecords.outcome_of({"setup": _Report("passed"), "call": _Report("passed")}) == ("passed", "")
    assert liverecords.outcome_of({"setup": _Report("skipped", ("f", 1, "Skipped: kept")), "call": None})[0] == "skipped"


class _Done:
    def __init__(self, stdout="left: nothing\n", returncode=0):
        self.stdout, self.stderr, self.returncode = stdout, "", returncode


class _FakeCluster:
    """A cluster at the seam of `liverun.end_cluster`: its `down` outputs come from `downs`, one for each call."""

    def __init__(self, run, tmp_path, name="rvtest-life-1a2b", kept=False, downs=None, last_down=None, timeline=()):
        self.name, self.region, self.kept, self.last_down, self.timeline = name, "us-east-2", kept, last_down, list(timeline)
        self.yaml, self.home, self.secrets = tmp_path / f"{name}.yaml", tmp_path / "home", []
        self.records = [tmp_path / "results" / "_session" / name]
        self.records[0].mkdir(parents=True)
        self.downs, self.down_calls = list(downs or [_Done()]), 0
        run.register(self)

    def down(self):
        self.down_calls += 1
        self.last_down = self.downs.pop(0) if self.downs else _Done()
        return self.last_down


def _guards():
    """A fake vast sweep and AWS check that log their calls. `left` sets what each one finds."""
    calls = {"sweep": [], "ids": [], "aws": [], "destroyed": [], "left": []}

    def sweep(labels, ids=None):
        calls["sweep"].append(labels)
        calls["ids"].append(ids)
        return ["0 left"] if not calls["destroyed"] else ["1 left", *calls["destroyed"], "0 left"]

    def aws_check(name, region):
        calls["aws"].append((name, region))
        return calls["left"]
    return calls, sweep, aws_check


def test_a_clean_cluster_ends_with_one_down_its_label_sweep_its_aws_check_and_no_problem(tmp_path):
    run = liverun.Run(tmp_path / "results", "run1")
    cluster = _FakeCluster(run, tmp_path, timeline=[{"t": 1.0, "instances": [{"id": 41}]}])
    calls, sweep, aws_check = _guards()
    assert liverun.end_cluster(run, cluster, sweep, aws_check) == []
    assert cluster.down_calls == 1
    # The label of a suite cluster is its own: the sweep takes every instance with it, no instance ID filter.
    assert calls["sweep"] == [["ray-vast:rvtest-life-1a2b"]] and calls["ids"] == [None] and calls["aws"] == [("rvtest-life-1a2b", "us-east-2")]
    ended = json.loads((run.dir / "ended" / "rvtest-life-1a2b.json").read_text())
    assert ended["problems"] == [] and ended["kept"] is False


@pytest.mark.parametrize("stdout, code", [("deleted key pair x\nleft: security group sg-1\n", 0), ("left: nothing\n", 1)])
def test_a_down_that_leaves_something_or_fails_is_a_problem_and_down_runs_once_more(tmp_path, stdout, code):
    run = liverun.Run(tmp_path / "results", "run1")
    cluster = _FakeCluster(run, tmp_path, downs=[_Done(stdout, code), _Done()])
    _, sweep, aws_check = _guards()
    assert liverun.end_cluster(run, cluster, sweep, aws_check) == [
        f"down left something (exit {code}): {' '.join(stdout.split())}"]
    assert cluster.down_calls == 2


def test_an_instance_that_the_sweep_still_finds_and_a_resource_that_aws_still_has_are_problems(tmp_path):
    run = liverun.Run(tmp_path / "results", "run1")
    cluster = _FakeCluster(run, tmp_path)
    calls, sweep, aws_check = _guards()
    calls["destroyed"].append("destroyed 41 (ray-vast:rvtest-life-1a2b)")
    calls["left"].append("volume vol-1")
    assert liverun.end_cluster(run, cluster, sweep, aws_check) == [
        "vast: 1 instance(s) with the cluster label after down: destroyed 41 (ray-vast:rvtest-life-1a2b)", "AWS left: volume vol-1"]


def test_the_secret_scan_of_a_cluster_reads_its_own_records_only_never_a_directory_with_a_similar_name(tmp_path):
    run = liverun.Run(tmp_path / "results", "run1")
    cluster = _FakeCluster(run, tmp_path)
    for scenario in ("node_facts", "node_facts_after"):  # a prefix glob matched both (an earlier bug)
        (tmp_path / "results" / scenario).mkdir(parents=True)
        (tmp_path / "results" / scenario / "probe.log").write_text("token: cluster-token-value\n")
    cluster.records.append(tmp_path / "results" / "node_facts")
    cluster.secrets.append("cluster-token-value")  # it arrives after `up`
    _, sweep, aws_check = _guards()
    assert liverun.end_cluster(run, cluster, sweep, aws_check) == [
        f"the secret scan found 1 file(s): {tmp_path / 'results' / 'node_facts' / 'probe.log'}"]


def test_a_kept_cluster_gets_no_down_no_sweep_and_no_aws_check_but_its_records_are_scanned(tmp_path):
    run = liverun.Run(tmp_path / "results", "run1")
    cluster = _FakeCluster(run, tmp_path, name="rvtest-life-keep", kept=True)
    (cluster.records[0] / "cli.log").write_text("-----BEGIN RSA PRIVATE KEY-----\n")
    calls, sweep, aws_check = _guards()
    problems = liverun.end_cluster(run, cluster, sweep, aws_check, after_down=lambda done: [f"S3 after down {done}"])
    assert problems == ["S3 after down None", f"the secret scan found 1 file(s): {cluster.records[0] / 'cli.log'}"]
    assert cluster.down_calls == 0 and calls["sweep"] == [] and calls["aws"] == []
    assert json.loads((run.dir / "ended" / "rvtest-life-keep.json").read_text())["kept"] is True


def test_a_cluster_that_a_scenario_already_ended_cleanly_gets_no_second_down_but_still_its_sweep_and_aws_check(tmp_path):
    run = liverun.Run(tmp_path / "results", "run1")
    cluster = _FakeCluster(run, tmp_path, name="gpu-24gb", last_down=_Done(),  # the tutorial test ran its `down`
                           timeline=[{"t": 1.0, "instances": [{"id": 41}]}, {"t": 2.0, "error": "ConnectionError"},
                                     {"t": 3.0, "instances": [{"id": 41}, {"id": 42}]}, {"t": 4.0, "instances": []}])
    calls, sweep, aws_check = _guards()
    seen = []
    assert liverun.end_cluster(run, cluster, sweep, aws_check, after_down=lambda done: seen.append(done) or []) == []
    assert cluster.down_calls == 0 and seen == [cluster.last_down]
    assert calls["sweep"] == [["ray-vast:gpu-24gb"]] and calls["aws"] == [("gpu-24gb", "us-east-2")]
    # gpu-24gb is not a suite name: a user can have a cluster of that name on the same account. The sweep may destroy
    # only the instances that this run saw for the cluster (its timeline), never every instance with the label.
    assert calls["ids"] == [[41, 42]]


def test_a_cluster_whose_down_in_a_scenario_left_something_gets_a_new_down(tmp_path):
    run = liverun.Run(tmp_path / "results", "run1")
    cluster = _FakeCluster(run, tmp_path, last_down=_Done("left: EC2 instance i-1\n", 1))
    _, sweep, aws_check = _guards()
    assert liverun.end_cluster(run, cluster, sweep, aws_check) == [] and cluster.down_calls == 1


def test_each_step_of_the_end_runs_and_is_a_problem_when_it_raises(tmp_path):
    run = liverun.Run(tmp_path / "results", "run1")
    cluster = _FakeCluster(run, tmp_path)
    cluster.secrets.append("cluster-token-value")
    (cluster.records[0] / "cli.log").write_text("cluster-token-value")

    def fails(text):
        def step(*args):
            raise ConnectionError(text)
        return step
    cluster.down = fails("ssh")
    problems = liverun.end_cluster(run, cluster, fails("vast is down"), fails("aws is down"), after_down=fails("no S3"))
    assert problems == ["down failed: ConnectionError: ssh", "the checks after down failed: ConnectionError: no S3",
                        "vast sweep failed: ConnectionError: vast is down", "AWS check failed: ConnectionError: aws is down",
                        f"the secret scan found 1 file(s): {cluster.records[0] / 'cli.log'}"]
    assert json.loads((run.dir / "ended" / "rvtest-life-1a2b.json").read_text())["problems"] == problems


def test_the_process_scan_reads_each_record_of_the_process_that_no_cluster_owns(tmp_path):
    run = liverun.Run(tmp_path / "results", "run1")
    run.secret("iam-user-secret")
    run.record("denials", "none").evidence("denials.txt", "iam-user-secret")
    (run.group_dir("restricted_user") / "user.log").write_text("iam-user-secret")
    cluster = _FakeCluster(run, tmp_path)
    owned = run.record("node_facts", "lifecycle", owner=cluster)
    owned.evidence("probe.log", "iam-user-secret")  # scanned when its cluster ends, not again here
    run.record("shim", "none").evidence("ok.txt", "nothing secret")
    assert run.scan_unowned() == ["_session/restricted_user/user.log", "denials/denials.txt"]


def test_a_secret_in_the_record_of_a_scenario_s_own_cluster_is_reported_once_by_that_cluster_s_end_not_by_the_process_scan(tmp_path):
    run = liverun.Run(tmp_path / "results", "run1")
    run.secret("iam-user-secret")
    record = run.record("down_recovery", "none")
    record.evidence("a/cli.log", "iam-user-secret")    # the scenario's own cluster records <record>/a
    record.evidence("check.txt", "iam-user-secret")    # the scenario's own file: no cluster owns it
    own = _FakeCluster(run, tmp_path, name="rvtest-own-1a2b")
    own.records = [record.dir / "a"]
    _, sweep, aws_check = _guards()
    assert liverun.end_cluster(run, own, sweep, aws_check) == [f"the secret scan found 1 file(s): {record.dir / 'a' / 'cli.log'}"]
    assert run.scan_unowned() == ["down_recovery/check.txt"]


AT_LIMIT = "WARNING worker 41 is at its process limit: {0} refused forks/threads (+{0}), pids 900 of 1280, worker ports in use 14 of 14"
GONE = "the node crashed or left the cluster"


@pytest.mark.parametrize("kind, job, post, warnings, word, reasons", [
    ("tuned", "COMPLETED", {}, [], "PASS", ["completed, node alive, no refused fork"]),
    ("tuned", "COMPLETED", {}, [AT_LIMIT.format(0)], "PASS", ["completed, node alive, no refused fork"]),
    # A tuned run uses the recommended settings: a refused fork means the advice is wrong.
    ("tuned", "COMPLETED", {"pids.events": "max 7"}, [], "FAIL", ["pids.events: 7 refused forks"]),
    ("tuned", "COMPLETED", {}, [AT_LIMIT.format(7)], "FAIL", ["a head WARNING line with new refused forks or thread starts"]),
    ("tuned", "DEGRADED", {}, [], "FAIL", ["the job did not complete (DEGRADED)"]),
    ("tuned", "COMPLETED", None, [], "FAIL", [GONE]),
    # A many run hangs, fails or goes on with fewer processes than it asked for; its refused forks are data.
    ("many", "HUNG", {"pids.events": "max 7"}, [AT_LIMIT.format(7)], "PASS",
     ["HUNG, warning seen, node alive, refused forks 7, 'No available ports' lines 0"]),
    ("many", "DEGRADED", {"no_port_errors": 4}, [AT_LIMIT.format(0)], "PASS",
     ["DEGRADED, warning seen, node alive, refused forks 0, 'No available ports' lines 4"]),
    ("many", "COMPLETED", {}, [AT_LIMIT.format(0)], "FAIL", ["the job did not fail (COMPLETED): no advice is needed at this size"]),
    ("many", "HUNG", None, [AT_LIMIT.format(0)], "FAIL", [GONE]),
    ("many", "HUNG", {"no_port_errors": 4}, [], "FAIL", ["no head pids/ports WARNING line for the node"]),
    # The job waited for CPUs with free worker ports: the verdict says that it did not reach the process limit.
    ("many", "HUNG", {}, [], "FAIL", ["no head pids/ports WARNING line for the node", (
        "no 'No available ports' line and no refused fork: the job hung for another reason (CPUs?), not at the process limit")]),
])
def test_the_verdict_of_one_run_of_a_process_limit_pair(kind, job, post, warnings, word, reasons):
    pre = {"node_id": "n1", "pids.events": "max 0", "no_port_errors": 0}
    assert pairs.verdict(kind, {"kind": job}, pre, None if post is None else {**pre, **post}, warnings) == (word, reasons)


def test_a_run_without_a_cluster_calls_no_cloud_guard_but_still_sums_up_the_process_scans(tmp_path):
    run = liverun.Run(tmp_path, "run1")
    run.record("shim", "none")
    (run.dir / "scan_gw0.txt").write_text("wheel/x.txt\n")

    def no_cloud(*args):
        raise AssertionError("a free run calls no cloud API")
    assert liverun.end_of_run(run.dir, "ray-vast-test-20261016", no_cloud, no_cloud) == (
        ["the secret scan found 1 file(s): wheel/x.txt"], [])


def test_a_false_check_is_recorded_and_the_test_goes_on_and_a_false_require_stops_it(tmp_path):
    record = liverecords.Recorder(tmp_path, "head_exposure", fixture="aws_only")
    assert record.check("port 6379 closed", False, "open") is False
    record.require("port 8265 closed", True)
    with pytest.raises(AssertionError, match="the head IP is known: none"):
        record.require("the head IP is known", False, "none")
    assert record.failed_checks() == ["port 6379 closed", "the head IP is known"]
    assert [c["ok"] for c in record.result["checks"]] == [False, True, False]


def test_a_poller_sample_lists_the_instances_of_its_label_and_keeps_each_join_token_once_as_a_secret(tmp_path):
    listing = [{"id": 1, "label": "ray-vast:rvtest-x-1a2b", "actual_status": "running", "extra_env": [["RAYVAST_JOIN_TOKEN", "jt-1"]]},
               {"id": 2, "label": "ray-vast:rvtest-x-1a2b-old", "extra_env": [["RAYVAST_JOIN_TOKEN", "jt-2"]]}]

    class Vast:
        def list_instances(self):
            if not listing:
                raise ConnectionError("vast is down")
            return list(listing)
    secrets = ["cluster-token"]
    poller = livepoller.Poller(Vast, "ray-vast:rvtest-x-1a2b", tmp_path / "timeline.jsonl", secrets)
    assert [i["id"] for i in poller.sample()["instances"]] == [1] and poller.sample()["instances"][0]["actual_status"] == "running"
    listing.clear()
    assert "error" in poller.sample() and len(poller.timeline) == 3  # one failed sample does not end the timeline
    assert secrets == ["cluster-token", "jt-1"]


# --- two workers on one public IP (sharedip.py) ------------------------------------------------------------------------
def test_the_hosts_for_two_workers_are_the_public_ips_of_two_or_more_machines_cheapest_pair_first():
    a, b, c, d = "203.0.113.20", "203.0.113.21", "203.0.113.22", "203.0.113.23"
    offers = [
        offer(11, 1, 0.30, public_ipaddr=a),
        offer(12, 1, 0.05, public_ipaddr=a),  # a second offer of machine 1: its cheapest offer counts
        offer(21, 2, 0.10, public_ipaddr=a),
        offer(31, 3, 0.02, public_ipaddr=b),  # one machine on the IP, with two offers: no second worker on the IP
        offer(32, 3, 0.03, public_ipaddr=b),
        offer(41, 4, 0.01, public_ipaddr=c),
        offer(51, 5, 0.50, public_ipaddr=c),
        offer(61, 6, 0.04, public_ipaddr=c),
        offer(71, 7, 0.01),  # no public IP in the offer
        offer(81, 8, 0.01, public_ipaddr=None),
        offer(91, 9, 0.20, public_ipaddr=d),
        offer(101, 10, 0.20, public_ipaddr=d),
    ]
    # The cheapest two machines: c 0.01 + 0.04, a 0.05 + 0.10, d 0.20 + 0.20. The machines of a group cheapest first.
    assert sharedip.public_ip_groups(offers, 2) == [(c, [4, 6, 5]), (a, [1, 2])]
    assert sharedip.public_ip_groups(offers, 9) == [(c, [4, 6, 5]), (a, [1, 2]), (d, [9, 10])]


def test_the_hairpin_value_of_each_worker_from_its_container_log_with_one_retry_of_a_failed_fetch():
    logs = {
        1: ["bootstrap: hairpin: True\nbootstrap: enrolled as slot slot-1"],
        2: ["", "bootstrap: hairpin: False\nbootstrap: enrolled as slot slot-2"],  # the first fetch failed
        3: ["bootstrap: enrolled as slot slot-3"],  # an older worker with no hairpin line
        4: ["bootstrap: hairpin: True"],  # a candidate, not enrolled yet: not a worker
        5: ["", ""],  # no log after the retry
    }
    fetched = []

    def fetch(instance_id):
        fetched.append(instance_id)
        return logs[instance_id].pop(0)

    assert sharedip.worker_hairpin([1, 2, 3, 4, 5], fetch) == ({1: True, 2: False, 3: None}, [5])
    assert fetched == [1, 2, 2, 3, 4, 5, 5]


NO_OFFER = "Node Launch Exception (no offers): node type 'pair': no rentable offer matches the node type query"
PAUSED = "Node Launch Exception (repeated enrollment failures): node type 'pair': 3 slots in a row ended ..."


@pytest.mark.parametrize("counts, rents, failures, expected", [
    ([0, 0], [], [(1500, NO_OFFER)], True),  # 300 s since the window opened, no instance, only "no rentable offer"
    ([0, 0], [1250], [(1500, NO_OFFER)], False),  # a rental 250 s ago
    ([0, 1], [], [(1500, NO_OFFER)], False),  # an instance is still there
    ([1, 0], [], [(1500, NO_OFFER)], False),  # one empty listing can miss an instance: two in a row are needed
    ([0, 0], [], [], False),  # nobody asked: no proof that vast lists nothing
    ([0, 0], [], [(1500, NO_OFFER), (1550, PAUSED)], False),  # the rent-loop breaker: launches can come back
    ([3, 0, 0], [1100], [(1150, PAUSED), (1500, NO_OFFER)], True),  # an instance, a rental and a pause before the last 300 s
])
def test_the_wait_on_one_public_ip_ends_with_no_outcome_after_5_min_of_no_rentable_offer(counts, rents, failures,
                                                                                       expected):
    assert sharedip.stalled(now=1500, since=1200, instance_counts=counts, rent_times=rents, failures=failures,
                            stall_s=300) is expected


@pytest.mark.parametrize("ips, skipped_ips, refused, expected", [
    (["203.0.113.20", "203.0.113.20"], [], False, "hairpin"),
    # The head refused the second candidate: it was rented before the first worker enrolled with no hairpin NAT.
    (["203.0.113.20"], [], True, "no_hairpin"),
    # The provider skipped the offers on the worker's IP (its `skipped the offers on public IP` line).
    (["203.0.113.20"], ["203.0.113.20"], False, "no_hairpin"),
    (["203.0.113.20"], ["203.0.113.99"], False, None),  # a skip on another IP proves nothing here
    (["203.0.113.20"], [], False, None),  # the second worker can still come
    (["203.0.113.20", "203.0.113.21"], [], False, None),
])
def test_the_outcome_on_one_public_ip(ips, skipped_ips, refused, expected):
    assert sharedip.outcome(ips, skipped_ips=skipped_ips, refused=refused) == expected
