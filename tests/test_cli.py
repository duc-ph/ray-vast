import base64
import functools
import http.server
import importlib.metadata
import itertools
import json
import os
import select
import shlex
import shutil
import socket
import subprocess
import sys
import threading
import time
import urllib.parse
from pathlib import Path

import boto3
import botocore.exceptions
import botocore.waiter
import pytest
import yaml
from botocore.awsrequest import AWSResponse
from moto import mock_aws

from ray_vast import cli, commands
from ray_vast.vast_api import VastClient, VastError

CLUSTER = "rvtest-ab12"
NAME = f"ray-vast-{CLUSTER}"  # of the AWS resources
LABEL = f"ray-vast:{CLUSTER}"  # of the vast instances
WORK = f"/home/ubuntu/{NAME}"  # the directory of the cluster on the head
REGION = "us-west-2"
VAST_KEY = "vast-secret-key-0123456789"
REAL_SSH = commands.Ssh
BOUNDARY_ARN = "arn:aws:iam::123456789012:policy/ray-vast-head-boundary"  # moto's account
CLUSTER_YAML = {
    "cluster_name": CLUSTER,
    "provider": {"image": "rayproject/ray:2.61.0-py311-cpu", "max_dollars_per_hour": 1.0},
    "head_node_type": "head",
    "available_node_types": {
        "head": {"resources": {"CPU": 0}, "node_config": {"region": REGION}},
        "gpu": {"resources": {"CPU": 4, "GPU": 1}, "max_workers": 0,
                "node_config": {"offer_query": {"gpu_ram": {"gte": 20000}}}},
    },
}


def with_provider(**fields):
    return {**CLUSTER_YAML, "provider": {**CLUSTER_YAML["provider"], **fields}}


class FakeSsh:
    """Records every call. A command that contains `fail_on` raises."""

    def __init__(self, fail_on=None, reason="", image_bytes="4500000000", image_info=None):
        """`image_info`: the stdout of the image probe; by default the marker line with Ray 2.61.0 and a shim path."""
        self.calls = []  # (kind, ip, command or remote path, stdin)
        self.fail_on, self.reason = fail_on, reason
        self.image_info = image_info or "RAYVAST_IMAGE_INFO 2.61.0 /site-packages/ray_vast/shim/librayvast_shim.so\n"
        self.image_bytes = image_bytes
        self.timeouts = {}  # command -> timeout it was run with

    @property
    def commands(self):
        return [c[2] for c in self.calls]

    def stdin_of(self, end):
        """The stdin of the one command that ends with `end`."""
        [stdin] = [c[3] for c in self.calls if c[3] is not None and c[2].endswith(end)]
        return stdin

    def index(self, part):
        """The position of the one command that contains `part`."""
        [i] = [i for i, c in enumerate(self.commands) if part in c]
        return i

    def run(self, ip, command, stdin=None, timeout=900):
        self.calls.append(("run", ip, command, stdin))
        self.timeouts[command] = timeout
        if self.fail_on and self.fail_on in command:
            raise commands.SshError(f"ssh {ip}: exit 1: {command}\n{self.reason}")
        if "docker image inspect" in command:
            return self.image_bytes + "\n"
        if "import os, ray, ray_vast" in command:
            return self.image_info
        return ""

    def copy(self, ip, local, remote):
        self.calls.append(("copy", ip, remote, None))


class FakeVast:
    def __init__(self, instances=()):
        self.instances = list(instances)

    def list_instances(self):
        return list(self.instances)

    def destroy_instance(self, instance_id):
        self.instances = [i for i in self.instances if i["id"] != instance_id]


def make_ubuntu_image(session, region):
    """moto reads MOTO_AMIS_PATH once per process, so other test files can make it too late. Make the "Ubuntu" image through
    the API instead: an image of a throwaway instance, owned by the test account, which the CLI is told to look up."""
    ec2 = session.client("ec2", region_name=region)
    base = "ami-12c6146b"  # one of moto's default images; `describe_images()` lists about 1300 of them and takes 3 s
    [seed] = ec2.run_instances(ImageId=base, MinCount=1, MaxCount=1)["Instances"]
    ec2.create_image(InstanceId=seed["InstanceId"], Name="ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-20260101")
    ec2.terminate_instances(InstanceIds=[seed["InstanceId"]])


@pytest.fixture(autouse=True)
def in_an_empty_directory(monkeypatch, tmp_path):
    """`cli.main` reads `.env` in the current directory: a developer's own `.env` must not reach the tests."""
    monkeypatch.chdir(tmp_path)


@pytest.fixture
def aws(monkeypatch):
    for k, v in {"AWS_ACCESS_KEY_ID": "x", "AWS_SECRET_ACCESS_KEY": "x", "AWS_DEFAULT_REGION": REGION}.items():
        monkeypatch.setenv(k, v)
    with mock_aws():
        session = boto3.Session(region_name=REGION)
        make_ubuntu_image(session, REGION)
        monkeypatch.setattr(commands, "UBUNTU_OWNER", session.client("sts").get_caller_identity()["Account"])
        yield session


@pytest.fixture
def cluster_yaml(tmp_path):
    path = tmp_path / "cluster.yaml"
    path.write_text(yaml.safe_dump(CLUSTER_YAML))
    return path


@pytest.fixture
def wheel(tmp_path):
    path = tmp_path / "ray_vast-0.0.0-py3-none-any.whl"
    path.write_bytes(b"wheel")
    return path


@pytest.fixture
def up(aws, cluster_yaml, wheel, tmp_path):
    """Return a function that runs `commands.up` with a FakeSsh and returns the FakeSsh."""
    def run(raw=CLUSTER_YAML, ssh=None, out=lambda m: None, session=aws):
        ssh = ssh or FakeSsh()
        commands.up(str(cluster_yaml), json.loads(json.dumps(raw)), session, ssh, wheel=wheel, vast_key=VAST_KEY,
                    operator_ip="203.0.113.7", state_dir=tmp_path / "state", sleep=lambda s: None, out=out)
        return ssh
    return run


@pytest.fixture
def down(aws, tmp_path):
    """Return a function that runs `commands.down` with a fake vast and returns the list of what is left."""
    def run(vast=None, sleep=lambda s: None, out=lambda m: None, session=aws):
        return commands.down(CLUSTER, REGION, session, vast or FakeVast(), tmp_path / "state", sleep=sleep, out=out)
    return run


def what_is_left(aws):
    """Everything in AWS that belongs to the cluster, found by tag or by name. Asks AWS directly, not through `commands`."""
    ec2, iam = aws.client("ec2"), aws.client("iam")
    live = ["pending", "running", "stopping", "stopped", "shutting-down"]
    left = [i["InstanceId"] for r in ec2.describe_instances(Filters=[
        {"Name": "tag:ray-vast-cluster", "Values": [CLUSTER]}, {"Name": "instance-state-name", "Values": live}])["Reservations"]
        for i in r["Instances"]]
    left += [k["KeyName"] for k in ec2.describe_key_pairs()["KeyPairs"]]
    left += [g["GroupId"] for g in ec2.describe_security_groups()["SecurityGroups"] if g["GroupName"] != "default"]
    for get, kwargs in ((iam.get_instance_profile, {"InstanceProfileName": NAME}), (iam.get_role, {"RoleName": NAME})):
        try:
            get(**kwargs)
            left.append(NAME)
        except iam.exceptions.NoSuchEntityException:
            pass
    return left


def aws_error(code, message="", times=None):
    """A `before-call` hook that fails with the AWS error `code`, always or only the first `times` times."""
    left = itertools.count() if times is None else iter(range(times))

    def hook(**kwargs):
        if next(left, None) is not None:
            raise botocore.exceptions.ClientError({"Error": {"Code": code, "Message": message}}, "op")
    hook.left = left
    return hook


def no_op_response(**kwargs):
    """A `before-call` hook result: AWS answers 200 and does nothing."""
    return AWSResponse("https://aws", 200, {}, None), {}


# --- up: the AWS resources ------------------------------------------------------------------------------------------------

def test_up_creates_every_resource(aws, up, tmp_path):
    ssh = up()
    ec2, iam = aws.client("ec2"), aws.client("iam")
    tag = {"Key": "ray-vast-cluster", "Value": CLUSTER}

    [head] = [i for r in ec2.describe_instances(Filters=[{"Name": "tag:ray-vast-cluster", "Values": [CLUSTER]}])["Reservations"]
              for i in r["Instances"]]
    assert head["InstanceType"] == "t3.large" and head["KeyName"] == NAME
    assert head["MetadataOptions"]["HttpTokens"] == "required"
    assert head["IamInstanceProfile"]["Arn"].endswith(f"instance-profile/{NAME}")
    disk = head["BlockDeviceMappings"][0]["Ebs"]
    assert disk["DeleteOnTermination"] is True
    volume = ec2.describe_volumes(VolumeIds=[disk["VolumeId"]])["Volumes"][0]
    assert volume["Size"] == 60 and tag in volume["Tags"]

    groups = ec2.describe_security_groups(Filters=[{"Name": "tag:ray-vast-cluster", "Values": [CLUSTER]}])["SecurityGroups"]
    groups.sort(key=lambda g: g["GroupName"])
    group_ids = [g["GroupId"] for g in groups]
    assert [g["GroupName"] for g in groups] == [f"{NAME}-{i}" for i in range(5)]
    assert sorted(g["GroupId"] for g in head["SecurityGroups"]) == sorted(group_ids)  # all 5 on the head's interface
    # The only open port: SSH from the operator.
    assert [(p["FromPort"], p["ToPort"], [r["CidrIp"] for r in p["IpRanges"]]) for g in groups for p in g["IpPermissions"]] == [
        (22, 22, ["203.0.113.7/32"])]

    role = iam.get_role(RoleName=NAME)["Role"]
    assert tag in role["Tags"] and role["PermissionsBoundary"]["PermissionsBoundaryArn"] == BOUNDARY_ARN
    profile = iam.get_instance_profile(InstanceProfileName=NAME)["InstanceProfile"]
    assert tag in profile["Tags"] and profile["Roles"][0]["RoleName"] == NAME
    assert iam.get_role_policy(RoleName=NAME, PolicyName="head")["PolicyDocument"]["Statement"] == [
        {"Effect": "Allow", "Action": ["ec2:DescribeSecurityGroups", "ec2:DescribeInstances"], "Resource": "*"},
        {"Effect": "Allow", "Action": ["ec2:AuthorizeSecurityGroupIngress", "ec2:RevokeSecurityGroupIngress"],
         "Resource": [f"arn:aws:ec2:{REGION}:123456789012:security-group/{g}" for g in group_ids]}]
    version = iam.get_policy_version(PolicyArn=BOUNDARY_ARN, VersionId="v1")["PolicyVersion"]["Document"]
    document = json.loads(urllib.parse.unquote(version)) if isinstance(version, str) else version
    assert document == json.loads((Path(commands.__file__).parent / "iam" / "ray-vast-head-boundary.json").read_text())

    [pair] = ec2.describe_key_pairs(KeyNames=[NAME])["KeyPairs"]
    key_file = tmp_path / "state" / CLUSTER / "ssh_key.pem"
    assert tag in pair["Tags"] and "PRIVATE KEY-----" in key_file.read_text()
    assert [oct(p.stat().st_mode & 0o777) for p in (key_file, key_file.parent)] == ["0o600", "0o700"]

    provider = yaml.safe_load(ssh.stdin_of("/cluster.yaml"))["provider"]
    assert provider["security_group_ids"] == group_ids and provider["head_ip"] == head["PublicIpAddress"]
    state = json.loads((tmp_path / "state" / f"{CLUSTER}.json").read_text())
    assert (state["head_instance_id"], state["security_group_ids"], state["role_name"]) == (head["InstanceId"], group_ids, NAME)


def test_up_takes_the_region_and_the_instance_type_from_the_head_node_type(aws, up):
    raw = json.loads(json.dumps(CLUSTER_YAML))
    raw["available_node_types"]["head"]["node_config"] = {"region": "eu-central-1", "instance_type": "m5.xlarge"}
    make_ubuntu_image(aws, "eu-central-1")
    ssh = up(raw)
    [head] = commands._head_instances(aws.client("ec2", region_name="eu-central-1"), CLUSTER)
    assert head["InstanceType"] == "m5.xlarge"
    assert commands._head_instances(aws.client("ec2", region_name=REGION), CLUSTER) == []
    assert yaml.safe_load(ssh.stdin_of("/cluster.yaml"))["provider"]["region"] == "eu-central-1"  # the provider on the head needs it


@pytest.mark.parametrize("may_create_policies", [True, False])
def test_up_uses_an_existing_boundary_policy_and_down_keeps_it(aws, up, down, may_create_policies):
    iam = aws.client("iam")
    iam.create_policy(PolicyName="ray-vast-head-boundary", PolicyDocument=json.dumps({"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": "ec2:DescribeInstances", "Resource": "*"}]}))
    if not may_create_policies:
        aws.events.register("before-call.iam.CreatePolicy", aws_error("AccessDenied"))
    up()
    assert down() == []
    [policy] = iam.list_policies(Scope="Local")["Policies"]
    assert policy["Arn"] == BOUNDARY_ARN and policy["DefaultVersionId"] == "v1"  # not replaced, not deleted


# What AWS answers for a missing boundary (seen live); moto does not check that it exists.
NO_BOUNDARY = "NoSuchEntity", f"Scope ARN: {BOUNDARY_ARN} does not exist or is not attachable."


@pytest.mark.parametrize("operation, error", [
    ("iam.CreateRole", NO_BOUNDARY), ("ec2.RunInstances", ("InvalidParameterValue", "Invalid IAM Instance Profile name"))])
def test_up_waits_until_a_new_boundary_policy_and_a_new_instance_profile_are_usable(aws, up, operation, error):
    hook = aws_error(*error, times=2)
    aws.events.register(f"before-call.{operation}", hook)
    up()
    assert next(hook.left, None) is None  # it failed twice


def test_up_does_not_retry_other_invalid_parameters(aws, up):
    aws.events.register("before-call.ec2.RunInstances", aws_error("InvalidParameterValue", "Invalid instance type", times=1))
    with pytest.raises(botocore.exceptions.ClientError, match="Invalid instance type"):
        up()


def test_up_without_the_boundary_policy_and_without_create_policy_stops_with_a_pointer_to_the_docs_and_leaves_nothing(aws, up, tmp_path):
    aws.events.register("before-call.iam.CreatePolicy", aws_error("AccessDenied"))
    aws.events.register("before-call.iam.CreateRole", aws_error(*NO_BOUNDARY))
    with pytest.raises(commands.CliError, match=r"An admin creates it once: https://duc-ph.github.io/ray-vast/reference/iam/#the-boundary-policy"):
        up()
    assert what_is_left(aws) == []
    assert not (tmp_path / "state" / f"{CLUSTER}.json").exists()  # so the next `up` can run at once


def test_up_in_a_region_without_a_default_vpc_stops_with_the_command_and_leaves_nothing(aws, up, tmp_path):
    aws.events.register("before-call.ec2.DescribeVpcs", lambda **kwargs: (AWSResponse("https://aws", 200, {}, None), {"Vpcs": []}))
    with pytest.raises(commands.CliError, match=f"`aws ec2 create-default-vpc --region {REGION}`"):
        up()
    assert what_is_left(aws) == [] and aws.client("iam").list_policies(Scope="Local")["Policies"] == []
    assert not (tmp_path / "state" / f"{CLUSTER}.json").exists()


# --- up: the steps on the head --------------------------------------------------------------------------------------------

@pytest.fixture
def run_line(tmp_path):
    """Return a function that runs a command line of the head in bash, with stand-ins (name -> script) for its programs."""
    def run(line, **programs):
        bin_dir = tmp_path / "bin"
        bin_dir.mkdir(exist_ok=True)
        for name, script in programs.items():
            tool = bin_dir / name.replace("_", "-")
            tool.write_text(f"#!/bin/sh\n{script}\n")
            tool.chmod(0o755)
        return subprocess.run(["bash", "-c", line], env={"PATH": f"{bin_dir}:/usr/bin:/bin"}, capture_output=True, text=True, check=False)
    return run


def test_up_waits_for_cloud_init_then_needs_only_a_working_docker(up, run_line):
    """Seen on a live head: `cloud-init status --wait` exited 2 ("done, with recoverable errors"),
    so `up` failed although cloud-init had ended. The head is ready when cloud-init has ended and Docker answers."""
    wait = up().commands[0]
    for cloud_init_exit, docker_exit in ((0, 0), (2, 0), (0, 1)):
        done = run_line(wait, cloud_init=f"echo waited; exit {cloud_init_exit}", sudo=f'[ "$1 $2" = "docker info" ] && exit {docker_exit}; exit 99')
        assert (done.returncode == 0) is (docker_exit == 0), (wait, cloud_init_exit, docker_exit)


def free_port():
    with socket.create_server(("127.0.0.1", 0)) as s:
        return s.getsockname()[1]


def docker_run(ssh, name):
    """The `docker run -d` command of the container `name`: its words, and its `-e` and `-v` values."""
    words = shlex.split(ssh.commands[ssh.index(f"docker run -d --name {name} ")])
    values = lambda option: [v for flag, v in itertools.pairwise(words) if flag == option]
    return words, dict(v.split("=", 1) for v in values("-e")), values("-v")


# Not WORK itself: a job could then replace `tmp-ray` with a link to `/`, and the next start of Grafana would mount that.
HEAD_VOLUMES = [f"{WORK}/config:{WORK}/config:ro", f"{WORK}/secrets:{WORK}/secrets:ro"]


def test_up_starts_the_head_with_tls_a_token_and_a_private_dashboard(up):
    messages = []
    ssh = up(out=messages.append)
    assert ssh.index("cloud-init") < ssh.index("docker build")  # it waits for the boot, once
    words, env, volumes = docker_run(ssh, "ray-vast-head")
    # The security groups let worker IPs reach all TCP ports of the head, so the dashboard must listen on localhost only.
    assert "--dashboard-host=127.0.0.1" in words
    # Ray ignores a wrong name and starts without TLS or without the token.
    secrets = f"{WORK}/secrets"
    private_ip = env.pop("RAYVAST_PRIVATE_IP")
    assert private_ip.startswith("10.") and env == {
        "RAY_USE_TLS": "1", "RAY_TLS_SERVER_CERT": f"{secrets}/head.pem", "RAY_TLS_SERVER_KEY": f"{secrets}/head.key",
        "RAY_TLS_CA_CERT": f"{secrets}/ca.pem", "RAY_AUTH_MODE": "token", "RAY_AUTH_TOKEN_PATH": f"{secrets}/token",
        "RAY_enable_autoscaler_v2": "1", "RAY_CLOUD_INSTANCE_ID": "head", "RAY_NODE_TYPE_NAME": "head",
        "LD_PRELOAD": "/site-packages/ray_vast/shim/librayvast_shim.so", "RAYVAST_LOCALHOST_PORTS": "6384,6385",
        "RAYVAST_AGENT_ROUTES": "/tmp/rayvast_agent_routes",
        "RAYVAST_PUBLIC_IP": env["RAYVAST_PUBLIC_IP"]}
    assert f"--node-ip-address={env['RAYVAST_PUBLIC_IP']}" in words and f"--autoscaling-config={WORK}/config/cluster.yaml" in words
    assert "--num-cpus=0" in words  # the head runs no tasks
    # PID 1 reaps, workers reach the head on the host's ports, and the container lives as long as Ray.
    assert "--init" in words and "--network host" in " ".join(words) and "--block" in words
    assert not any(w.startswith("--restart") for w in words)  # no self-healing: the workers of a dead head destroy themselves
    # Docker's default /dev/shm is 64 MB; Ray's object store (30% of RAM) then falls back to /tmp. Like Ray's
    # cluster launcher, the head host sets shm to 0.3 x 1.1 of its RAM, so it follows the head instance type.
    assert "--shm-size=$(awk '/MemTotal/ {print int($2 * 0.33)}' /proc/meminfo)k" in words
    # Without `provider.metrics`: no other container.
    assert volumes == HEAD_VOLUMES and not any("grafana" in c or "prometheus" in c for c in ssh.commands)
    assert not any("charts" in m for m in messages)
    assert ssh.index("write_head_files") < ssh.index("docker run -d")  # the CA key is made on the head
    assert ssh.commands[-1].endswith("ray status")  # `up` waited until Ray answered


def test_up_keeps_the_vast_key_off_command_lines_and_out_of_the_config(up, tmp_path):
    messages = []
    ssh = up(out=messages.append)
    key_command = f"umask 077 && cat > {WORK}/secrets/vast_api_key"
    assert [c[2] for c in ssh.calls if VAST_KEY in (c[3] or "")] == [key_command]
    assert VAST_KEY not in "\n".join([*ssh.commands, *messages, (tmp_path / "state" / f"{CLUSTER}.json").read_text()])
    assert ssh.commands[ssh.index("mkdir")] == f"mkdir -p -m 700 {WORK}/secrets {WORK}/build {WORK}/config"


# The stdout of `docker run --rm rayproject/ray:2.61.0-py311-gpu ...`: the NVIDIA ENTRYPOINT prints a banner
# before it runs the command.
NVIDIA_BANNER = "\n==========\n== CUDA ==\n==========\n\nCUDA Version 12.1.1\n\nWARNING: The NVIDIA Driver was not detected.\n\n"


@pytest.mark.parametrize("version, warns", [("2.61.3", False), ("2.62.0", True)])
def test_up_reads_the_image_info_after_an_entrypoint_banner_and_warns_about_an_untested_ray_version(up, version, warns):
    messages = []
    ssh = up(ssh=FakeSsh(image_info=NVIDIA_BANNER + f"RAYVAST_IMAGE_INFO {version} /py3.11/shim.so\n"), out=messages.append)
    assert docker_run(ssh, "ray-vast-head")[1]["LD_PRELOAD"] == "/py3.11/shim.so"
    assert any(m.startswith("warning: ") and version in m for m in messages) == warns


def test_up_without_the_image_info_line_stops_with_a_clear_error(up):
    with pytest.raises(commands.CliError, match="RAYVAST_IMAGE_INFO"):
        up(ssh=FakeSsh(image_info=NVIDIA_BANNER + "2.61.0\n/some/path\n"))


def test_up_shows_config_warnings(up):
    raw = json.loads(json.dumps(CLUSTER_YAML))
    raw["available_node_types"]["gpu"]["resources"]["CPU"] = 55
    messages = []
    up(raw, out=messages.append)
    assert messages[0].startswith("warning:") and "above 54" in messages[0]


def test_up_announces_the_image_pull_before_it_starts_and_gives_it_30_minutes(up):
    timeline, ssh = [], FakeSsh()
    up(ssh=ssh, out=lambda m: timeline.append((m, len(ssh.calls))))
    build = ssh.index("sudo docker build")
    [announced] = [calls for m, calls in timeline if "can take many minutes; the limit is 30 minutes" in m]
    assert announced == build and ssh.timeouts[ssh.commands[build]] == 1800


@pytest.mark.parametrize("image_bytes, expected", [("4500000000", 5), ("", None)])
def test_up_writes_the_image_size_into_the_head_config(up, image_bytes, expected):
    ssh = up(ssh=FakeSsh(image_bytes=image_bytes))
    assert yaml.safe_load(ssh.stdin_of("/cluster.yaml"))["provider"].get("image_size_gb") == expected


def test_ssh_run_has_a_timeout_and_sends_secrets_on_stdin(monkeypatch, tmp_path):
    seen = {}

    def fake_run(argv, **kwargs):
        seen.update(argv=argv, **kwargs)
        raise subprocess.TimeoutExpired(argv, kwargs["timeout"])
    monkeypatch.setattr(subprocess, "run", fake_run)
    with pytest.raises(commands.SshError, match=r"ssh 192\.0\.2\.4: timed out after 5 s: true"):
        commands.Ssh(tmp_path / "k.pem", tmp_path / "known_hosts").run("192.0.2.4", "true", stdin="secret-on-stdin", timeout=5)
    assert seen["timeout"] == 5 and seen["input"] == "secret-on-stdin" and "secret-on-stdin" not in seen["argv"]


def user_data(aws):
    """The cloud-init config that `up` gave to the head."""
    ec2 = aws.client("ec2")
    [head] = commands._head_instances(ec2, CLUSTER)
    data = ec2.describe_instance_attribute(InstanceId=head["InstanceId"], Attribute="userData")["UserData"]["Value"]
    return base64.b64decode(data).decode()


@pytest.mark.skipif(not os.path.exists("/usr/sbin/sshd"), reason="needs sshd")
@pytest.mark.parametrize("known, server, reason", [
    ("from up", "the head", "Permission denied"),  # the host key is good: ssh goes on to the login, which this sshd refuses
    ("from up", "another machine", "Host key verification failed"),
    ("from an older version", "the head", "Permission denied"),  # `<ip> <key>`, as ssh itself wrote it at the first connection
    ("nothing", "the head", "Host key verification failed")])
def test_ssh_talks_only_to_a_server_with_the_host_key_that_up_gave_to_the_head(aws, up, tmp_path, monkeypatch, known, server, reason):
    known_hosts = tmp_path / "state" / f"{CLUSTER}.known_hosts"

    class FirstContact(FakeSsh):
        def run(self, *args, **kwargs):
            assert known_hosts.exists()  # the key is pinned before the first connection
            return super().run(*args, **kwargs)
    up(ssh=FirstContact())
    config = user_data(aws)
    assert config.startswith("#cloud-config\n")
    key = tmp_path / "host_key"
    if server == "the head":
        key.write_text(yaml.safe_load(config)["ssh_keys"]["ed25519_private"])
        key.chmod(0o600)
    else:
        subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(key)], check=True)
    if known == "from an older version":
        public = subprocess.run(["ssh-keygen", "-y", "-f", str(key)], capture_output=True, text=True, check=True).stdout
        known_hosts.write_text(f"127.0.0.1 {public}")
    elif known == "nothing":
        known_hosts.unlink()

    port = free_port()
    # `Ssh` always uses port 22, so an `ssh` first in the PATH adds the port of this server.
    wrapper = tmp_path / "bin" / "ssh"
    wrapper.parent.mkdir()
    wrapper.write_text(f'#!/bin/sh\nexec {shutil.which("ssh")} -F none -p {port} "$@"\n')
    wrapper.chmod(0o755)
    monkeypatch.setenv("PATH", f"{wrapper.parent}:{os.environ['PATH']}")
    sshd = subprocess.Popen(["/usr/sbin/sshd", "-D", "-e", "-f", "/dev/null", "-h", str(key), "-p", str(port), "-o", "ListenAddress=127.0.0.1",
                             "-o", "PidFile=none", "-o", "AuthorizedKeysFile=none"], stderr=subprocess.DEVNULL)
    try:
        for _ in range(100):
            try:
                socket.create_connection(("127.0.0.1", port)).close()
                break
            except OSError:
                time.sleep(0.05)
        with pytest.raises(commands.SshError, match=reason):
            REAL_SSH(tmp_path / "state" / CLUSTER / "ssh_key.pem", known_hosts).run("127.0.0.1", "true", stdin=VAST_KEY)
    finally:
        sshd.kill()
        sshd.wait()


def test_the_private_host_key_reaches_only_the_user_data_also_when_up_fails(aws, fake_ssh, home, cluster_yaml, wheel, capsys):
    aws.events.register("before-call.ec2.RunInstances", aws_error("InsufficientInstanceCapacity", "no capacity"))
    seen = []
    aws.events.register("provide-client-params.ec2.RunInstances", lambda params, **kwargs: seen.append(params["UserData"]))
    assert main_up(cluster_yaml, wheel) == 1
    aws.events.unregister("before-call.ec2.RunInstances")
    private_lines = yaml.safe_load(seen[0])["ssh_keys"]["ed25519_private"].splitlines()[3:-1]  # the lines before: the same in many keys
    written = "".join(p.read_text() for p in (home / ".ray-vast").rglob("*") if p.is_file())
    assert not any(line in "".join(capsys.readouterr()) + written for line in private_lines)


def test_a_command_that_fails_on_the_head_is_an_error(monkeypatch, tmp_path):
    monkeypatch.setattr(subprocess, "run", lambda argv, **kwargs: subprocess.CompletedProcess(argv, 3, "", "no space left"))
    with pytest.raises(commands.SshError, match=r"exit 3: true\nno space left"):
        commands.Ssh(tmp_path / "k.pem", tmp_path / "known_hosts").run("192.0.2.4", "true")


# --- down -----------------------------------------------------------------------------------------------------------------

def test_down_removes_every_resource_and_only_ours(aws, up, down, tmp_path):
    up()
    (tmp_path / "state" / f"{CLUSTER}.known_hosts").write_text("192.0.2.4 ssh-ed25519 AAAA")
    vast = FakeVast([{"id": 1, "label": LABEL}, {"id": 2, "label": LABEL}, {"id": 3, "label": "ray-vast:other"}, {"id": 4, "label": None}])
    messages = []
    assert down(vast, out=messages.append) == [] and messages[-1] == "left: nothing"
    assert what_is_left(aws) == [] and [i["id"] for i in vast.instances] == [3, 4]
    assert list((tmp_path / "state").iterdir()) == []  # also the private SSH key and the token


def test_down_never_deletes_a_group_or_a_key_pair_of_the_same_name_without_our_tag(aws, down):
    ec2 = aws.client("ec2")
    group = ec2.create_security_group(GroupName=f"{NAME}-0", Description="not ours")["GroupId"]
    ec2.create_key_pair(KeyName=NAME)
    assert down() == []  # it is not ours, so it is not "left"
    assert what_is_left(aws) == [NAME, group]


def test_down_waits_for_the_network_interface_to_go(aws, up, down):
    up()
    hook = aws_error("DependencyViolation", times=3)
    aws.events.register("before-call.ec2.DeleteSecurityGroup", hook)
    assert down() == [] and next(hook.left, None) is None


@pytest.mark.parametrize("operation, left", [
    ("ec2.TerminateInstances", ["EC2 instance i-"]), ("ec2.DeleteSecurityGroup", ["security group sg-"] * 5),
    ("ec2.DeleteKeyPair", ["key pair ray-vast-"]), ("iam.DeleteInstanceProfile", ["instance profile ray-vast-"]),
    ("iam.DeleteRole", ["role ray-vast-"])])
def test_down_reports_each_kind_of_resource_that_could_not_be_removed(aws, up, down, monkeypatch, operation, left):
    up()
    monkeypatch.setattr(botocore.waiter.Waiter, "wait", lambda self, **kwargs: None)  # the head never terminates; do not wait for it
    aws.events.register(f"before-call.{operation}", no_op_response)
    found = down()
    assert len(found) == len(left) and all(item.startswith(start) for item, start in zip(found, left))


def test_down_after_up_failed_at_each_aws_step_leaves_nothing(aws, up, down, tmp_path):
    def fail(**kwargs):
        raise RuntimeError("injected failure")
    for operation in ("iam.CreateRole", "ec2.CreateKeyPair", "ec2.CreateSecurityGroup", "ec2.AuthorizeSecurityGroupIngress",
                      "iam.PutRolePolicy", "iam.CreateInstanceProfile", "iam.AddRoleToInstanceProfile", "ec2.RunInstances"):
        failing = boto3.Session(region_name=REGION)
        failing.events.register(f"before-call.{operation}", fail)
        with pytest.raises(RuntimeError, match="injected"):
            up(session=failing)
        if operation != "iam.CreateRole":  # `down` finds the region of the cluster, also after an edit of the YAML
            assert json.loads((tmp_path / "state" / f"{CLUSTER}.json").read_text())["region"] == REGION
        assert down() == [] and what_is_left(aws) == [], operation


@pytest.mark.slow  # one full up and down per SSH call
def test_down_after_up_failed_at_each_ssh_step_leaves_nothing(aws, up, down):
    class FailsFrom(FakeSsh):
        """Each call from number `first` on fails: the retry loops swallow a single SshError."""
        def __init__(self, first):
            super().__init__()
            self.first = first

        def run(self, ip, command, stdin=None, timeout=900):
            if len(self.calls) >= self.first:
                raise commands.SshError("injected")
            return super().run(ip, command, stdin, timeout)

        def copy(self, ip, local, remote):
            self.run(ip, remote)

    ssh_calls = len(up(with_provider(metrics=True)).calls)  # with metrics: all steps
    assert down() == [] and ssh_calls >= 10
    for first in range(ssh_calls):
        with pytest.raises(commands.CliError):
            up(with_provider(metrics=True), ssh=FailsFrom(first))
        vast = FakeVast([{"id": 9, "label": LABEL}])
        assert down(vast) == [] and what_is_left(aws) == [] and vast.instances == [], first


def test_down_terminates_the_head_before_it_destroys_vast_instances_and_waits_for_it(aws, up, down, monkeypatch):
    up()
    [head] = commands._head_instances(aws.client("ec2"), CLUSTER)
    order = []
    aws.events.register("before-call.ec2.TerminateInstances", lambda **kw: order.append("terminate head"))

    class Vast(FakeVast):
        def destroy_instance(self, instance_id):
            order.append(f"destroy vast {instance_id}")
            super().destroy_instance(instance_id)
    vast = Vast([{"id": 1, "label": LABEL}])

    def wait(self, **kwargs):  # the head rents one more instance while it shuts down
        order.append(self.name)
        assert kwargs["InstanceIds"] == [head["InstanceId"]]
        vast.instances.append({"id": 9, "label": LABEL})
    monkeypatch.setattr(botocore.waiter.Waiter, "wait", wait)
    assert down(vast) == [] and vast.instances == []
    assert order == ["terminate head", "destroy vast 1", "InstanceTerminated", "destroy vast 9"]


def test_down_sweeps_again_until_vast_lists_no_instance_of_the_cluster(down, caplog):
    """vast can refuse a destroy once, and a late rental can appear; `down` lists again until none."""
    class LateVast(FakeVast):
        lists = 0

        def list_instances(self):
            self.lists += 1
            if self.lists == 2:
                self.instances.append({"id": 5, "label": LABEL})
            return super().list_instances()

        def destroy_instance(self, instance_id):
            if self.lists == 1 and instance_id == 1:
                raise VastError(f"DELETE /instances/{instance_id}/: HTTP 500: busy", status=500)
            super().destroy_instance(instance_id)

    vast, sleeps = LateVast([{"id": 1, "label": LABEL}, {"id": 2, "label": LABEL}, {"id": 3, "label": "ray-vast:other"}]), []
    assert down(vast, sleep=sleeps.append) == []
    assert [i["id"] for i in vast.instances] == [3] and sleeps == [5, 5]
    assert "HTTP 500: busy" in caplog.text


def test_down_with_a_refused_destroy_claims_no_success_and_waits_once(aws, up, down):
    """vast lists the instance, but refuses to destroy it (a key without the permission)."""
    class RefusingVast(FakeVast):
        def destroy_instance(self, instance_id):
            raise VastError(f"DELETE /instances/{instance_id}/: HTTP 403: no permission", status=403)

    up()
    messages, sleeps = [], []
    assert down(RefusingVast([{"id": 1, "label": LABEL}]), sleep=sleeps.append, out=messages.append) == ["vast instance 1"]
    assert what_is_left(aws) == []
    assert messages[-1].startswith("vast cleanup failed") and "run `ray-vast down` again" in messages[-1]
    assert not [m for m in messages if m.startswith("destroyed")]
    assert sleeps == [5] * 61  # the sweep before the head is terminated uses the 5 minutes; the sweep after it tries once


def test_down_does_not_sweep_vast_when_the_head_could_not_be_told_to_terminate(aws, up, down):
    """The head is alive and would rent again."""
    up()
    aws.events.register("before-call.ec2.TerminateInstances", aws_error("UnauthorizedOperation"))
    vast, messages = FakeVast([{"id": 1, "label": LABEL}]), []
    with pytest.raises(botocore.exceptions.ClientError, match="UnauthorizedOperation"):
        down(vast, out=messages.append)
    assert [i["id"] for i in vast.instances] == [1]
    assert len(messages) == 1 and "the head and vast instances can still run and cost money" in messages[0]


@pytest.fixture
def vast_server():
    """`vast_server(body)` starts a local HTTP server that answers each GET with 200 and `body`; returns its URL."""
    servers = []

    def start(body):
        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body.encode())

            def log_message(self, *args):
                pass
        servers.append(http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler))
        threading.Thread(target=servers[-1].serve_forever, args=(0.05,), daemon=True).start()
        return f"http://127.0.0.1:{servers[-1].server_port}"
    yield start
    for server in servers:
        server.shutdown()
        server.server_close()


@pytest.mark.parametrize("key, body, reason", [
    ("k", "<html>busy</html>", "JSONDecodeError"), ("k", '{"success": false}', "KeyError"), ("k", '{"instances": {}}', "TypeError"),
    ("k", '{"instances": [null]}', "AttributeError"), ("k", json.dumps({"instances": [{"label": LABEL}]}), "KeyError"),
    ("s3cret\u201d", "{}", "UnicodeEncodeError")])
def test_down_cleans_aws_when_the_vast_client_fails_with_another_error(aws, up, down, vast_server, key, body, reason):
    up()
    messages = []
    vast = VastClient(key, base_url=vast_server(body), sleep=lambda s: None)
    assert down(vast, out=messages.append) == ["vast instances (not checked)"] and what_is_left(aws) == []
    assert messages[-1].startswith("vast cleanup failed") and reason in messages[-1] and "s3cret" not in messages[-1]


# --- the public seam: `ray_vast.cli.main(argv)` -> `commands.run` -----------------------------------------------------

@pytest.fixture
def home(monkeypatch, tmp_path):
    """A fake home (state dir `~/.ray-vast`), no AWS_PROFILE, a vast key in the environment, a fixed operator IP."""
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    (tmp_path / "home").mkdir()
    monkeypatch.delenv("AWS_PROFILE", raising=False)
    monkeypatch.setenv("VAST_API_KEY", VAST_KEY)
    monkeypatch.setattr(commands, "_public_ip", lambda: "203.0.113.7")
    return tmp_path / "home"


@pytest.fixture
def fake_ssh(aws, home, monkeypatch):
    """The FakeSsh that `run` gets instead of the `Ssh` class (a subprocess boundary)."""
    # `run` builds its own session; give it the moto one (with its hooks).
    monkeypatch.setattr(boto3, "Session", lambda region_name: aws)
    ssh = FakeSsh()
    monkeypatch.setattr(commands, "Ssh", lambda key_file, known_hosts: ssh)
    return ssh


@pytest.fixture
def installed(monkeypatch, tmp_path):
    """ray-vast runs as an installed package (`pip install ray-vast`): no pyproject.toml above the package."""
    # A patch, not a boundary fake: the other way is to install the package into a fresh venv per test (slow).
    monkeypatch.setattr(commands, "SOURCE_TREE", tmp_path / "site-packages")


@pytest.fixture
def running_cluster(aws, fake_ssh, cluster_yaml, wheel, monkeypatch):
    """`up` ran. Return the head IP. attach and dashboard use the real Ssh class, over a patched subprocess."""
    assert main_up(cluster_yaml, wheel) == 0
    monkeypatch.setattr(commands, "Ssh", REAL_SSH)
    monkeypatch.setattr(commands, "down", functools.partial(commands.down, sleep=lambda s: None))
    return commands._head_instances(aws.client("ec2"), CLUSTER)[0]["PublicIpAddress"]


def main_up(cluster_yaml, wheel, raw=None):
    if raw:
        cluster_yaml.write_text(yaml.safe_dump(raw))
    return cli.main(["up", str(cluster_yaml), "--wheel", str(wheel)])


@pytest.mark.parametrize("command, text, problem", [
    ("up", None, "cannot read"), ("dashboard", None, "cannot read"),
    ("down", "cluster_name: x\nprovider: {region: us-west-2\n", "line"),  # an unclosed flow mapping: a YAML syntax error
    ("down", "- just\n- a list\n", "mapping"), ("down", "{}", "cluster_name"),
    ("up", yaml.safe_dump({**CLUSTER_YAML, "cluster_name": "bad name"}), "cluster_name 'bad name' must match"),
    ("up", yaml.safe_dump({**CLUSTER_YAML, "cluster_name": "abc\n"}), "must match"),  # the name goes into shell commands on the head
    ("up", yaml.safe_dump({**CLUSTER_YAML, "available_node_types": {}}), "region"),
    ("up", yaml.safe_dump(with_provider(vast_api_url="https://evil.example")), "provider.vast_api_url"),  # it would get the vast key
    ("up", yaml.safe_dump(with_provider(max_dollars_per_hour=-1)), "max_dollars_per_hour")])
def test_main_with_a_bad_yaml_prints_one_line_and_creates_nothing(aws, fake_ssh, tmp_path, installed, capsys, command, text, problem):
    path = tmp_path / "bad.yaml"
    if text is not None:
        path.write_text(text)
    assert cli.main([command, str(path)]) == 1
    err = capsys.readouterr().err
    assert err.startswith(f"ray-vast {command}: ") and problem in err and err.count("\n") == 1 and VAST_KEY not in err
    assert what_is_left(aws) == [] and fake_ssh.calls == []


def test_main_up_that_fails_in_aws_names_the_permission_and_points_to_down(aws, fake_ssh, cluster_yaml, wheel, capsys):
    aws.events.register("before-call.iam.CreateRole", aws_error("AccessDenied", "no iam:CreateRole"))
    assert main_up(cluster_yaml, wheel) == 1
    err = capsys.readouterr().err
    assert "AWS error AccessDenied: no iam:CreateRole" in err and "lacks a permission" in err and f"ray-vast down {cluster_yaml}" in err
    assert what_is_left(aws) == []


@pytest.mark.parametrize("leftover", ["head", "state file"])
def test_main_up_on_an_existing_cluster_stops_before_creating_anything(aws, fake_ssh, down, home, cluster_yaml, wheel, capsys, leftover):
    assert main_up(cluster_yaml, wheel) == 0
    if leftover == "head":
        (home / ".ray-vast" / f"{CLUSTER}.json").unlink()
    else:
        assert down() == []  # `down` with another state directory: the state file in `home` stays
    before = what_is_left(aws)
    fake_ssh.calls.clear()
    assert main_up(cluster_yaml, wheel) == 1
    err = capsys.readouterr().err
    assert "already exists; use `ray-vast down` first" in err
    assert "to remove what was created" not in err  # that hint would end a good cluster
    assert what_is_left(aws) == before and fake_ssh.calls == []


UP_THAT_BLOCKS = """
import sys, threading
from ray_vast import cli, commands
commands._public_ip = lambda: "203.0.113.7"
commands.up = lambda *a, **kw: threading.Event().wait()  # the AWS and SSH work; it blocks so that the test sees the stream mid-run
cli.main(sys.argv[1:])
"""


@pytest.mark.slow  # starts a Python process
def test_main_up_progress_lines_reach_a_pipe_at_once(cluster_yaml, wheel, tmp_path):
    env = {**os.environ, "HOME": str(tmp_path), "VAST_API_KEY": VAST_KEY, "AWS_ACCESS_KEY_ID": "x", "AWS_SECRET_ACCESS_KEY": "x"}
    env.pop("AWS_PROFILE", None)
    proc = subprocess.Popen([sys.executable, "-c", UP_THAT_BLOCKS, "up", str(cluster_yaml), "--wheel", str(wheel)],
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env)
    try:
        ready, _, _ = select.select([proc.stdout], [], [], 15)
        assert ready, f"no stdout line while `up` runs; stderr: {proc.stderr.read1().decode() if proc.poll() is not None else ''}"
        assert str(wheel) in proc.stdout.readline().decode()
    finally:
        proc.kill()
        proc.wait()


def test_main_attach_opens_a_shell_on_the_head_with_the_generated_key(running_cluster, home, cluster_yaml, monkeypatch):
    calls = []
    monkeypatch.setattr(subprocess, "call", lambda argv: calls.append(argv) or 7)
    assert cli.main(["attach", str(cluster_yaml)]) == 7  # ssh's exit code is passed on
    [argv] = calls
    assert argv[0] == "ssh" and argv[argv.index("-i") + 1] == str(home / ".ray-vast" / CLUSTER / "ssh_key.pem")
    assert f"UserKnownHostsFile={home}/.ray-vast/{CLUSTER}.known_hosts" in argv and argv[-2:] == ["-t", f"ubuntu@{running_cluster}"]


@pytest.mark.parametrize("metrics", [False, True])
def test_main_dashboard_saves_the_token_says_how_to_use_it_and_opens_the_tunnel(running_cluster, home, cluster_yaml, monkeypatch, capsys, metrics):
    cluster_yaml.write_text(yaml.safe_dump(with_provider(metrics=metrics)))
    directory = home / ".ray-vast" / CLUSTER
    token_file = directory / "token"
    token_file.write_text("old-token")
    token_file.chmod(0o644)
    directory.chmod(0o755)
    real_run, ran, tunnels = subprocess.run, [], []
    monkeypatch.setattr(subprocess, "run", lambda argv, **kw: ran.append(argv) or subprocess.CompletedProcess(argv, 0, "tok-abc\n", ""))

    def open_tunnel(argv):
        tunnels.append((argv, capsys.readouterr().out))
        raise KeyboardInterrupt  # Ctrl-C is the normal way to close it; subprocess.call kills the ssh child before it raises
    monkeypatch.setattr(subprocess, "call", open_tunnel)
    port = free_port()
    assert cli.main(["dashboard", str(cluster_yaml), "-p", str(port)]) == 0
    assert ran[0][-2:] == [f"ubuntu@{running_cluster}", f"cat {WORK}/secrets/token"]
    assert token_file.read_text() == "tok-abc"
    assert [oct(p.stat().st_mode & 0o777) for p in (token_file, directory)] == ["0o600", "0o700"]
    [(tunnel, out)] = tunnels
    forwards = ["-L", f"{port}:127.0.0.1:8265", *(["-L", "3000:127.0.0.1:3000"] if metrics else [])]  # Grafana
    assert tunnel[-2 - len(forwards):] == ["-N", *forwards, f"ubuntu@{running_cluster}"]
    assert capsys.readouterr().out == "tunnel closed\n"
    # What the user reads before the tunnel opens: the address, and two commands that work in a shell.
    assert f"dashboard at http://127.0.0.1:{port} " in out and f"--address http://127.0.0.1:{port}\n" in out and "tok-abc" not in out
    export = next(line for line in out.splitlines() if line.startswith("  export "))
    show = next(line for line in out.splitlines() if "get it with: " in line).split("get it with: ")[1]
    done = real_run(["bash", "-c", f'{export}; {show}; echo; echo "$RAY_AUTH_MODE $RAY_AUTH_TOKEN_PATH"'], capture_output=True, text=True, check=True)
    assert done.stdout == f"tok-abc\ntoken {token_file}\n"


def test_only_attach_leaves_agent_and_x11_forwarding_to_the_ssh_config_of_the_user(running_cluster, cluster_yaml, tmp_path, monkeypatch):
    config = tmp_path / "ssh_config"
    config.write_text("Host *\n  ForwardAgent yes\n  ForwardX11 yes\n")
    real_run, resolved = subprocess.run, []

    def resolve(argv, **kwargs):
        """What the real ssh makes of the command line and the config of the user."""
        done = real_run(["ssh", "-G", "-F", str(config), *argv[1:]], capture_output=True, text=True, check=True)
        resolved.append({line for line in done.stdout.splitlines() if line.startswith(("forwardagent ", "forwardx11 "))})
        return subprocess.CompletedProcess(argv, 0, "tok-abc", "")
    monkeypatch.setattr(subprocess, "run", resolve)
    monkeypatch.setattr(subprocess, "call", lambda argv: resolve(argv).returncode)
    assert cli.main(["dashboard", str(cluster_yaml), "--port", str(free_port())]) == 0
    assert cli.main(["attach", str(cluster_yaml)]) == 0
    off, on = {"forwardagent no", "forwardx11 no"}, {"forwardagent yes", "forwardx11 yes"}
    assert resolved == [off, off, on]  # the token, the tunnel, the shell


def test_main_dashboard_with_a_busy_port_stops_before_ssh(running_cluster, cluster_yaml, monkeypatch, capsys):
    monkeypatch.setattr(subprocess, "call", lambda argv: pytest.fail("ssh started"))
    capsys.readouterr()
    with socket.create_server(("127.0.0.1", 0)) as other:  # it would get the token of the user
        port = other.getsockname()[1]
        assert cli.main(["dashboard", str(cluster_yaml), "--port", str(port)]) == 1
    out, err = capsys.readouterr()
    assert out == "" and f"port {port} " in err and "`--port`" in err and err.count("\n") == 1


def test_dashboard_quotes_a_path_with_a_space(tmp_path):
    class Tunnel(FakeSsh):
        def interactive(self, ip, *args):
            return 0
    messages = []
    commands.dashboard(Tunnel(), "192.0.2.4", tmp_path / "my state", CLUSTER, free_port(), out=messages.append)
    assert sum(f"'{tmp_path}/my state/{CLUSTER}/token'" in m for m in messages) == 2


@pytest.mark.parametrize("command", ["attach", "dashboard"])
def test_main_attach_and_dashboard_without_the_key_or_a_running_head_exit_1(running_cluster, aws, home, cluster_yaml, capsys, command):
    (home / ".ray-vast" / CLUSTER / "ssh_key.pem").unlink()
    assert cli.main([command, str(cluster_yaml)]) == 1
    assert f"no SSH key for cluster {CLUSTER}" in capsys.readouterr().err
    [head] = commands._head_instances(aws.client("ec2"), CLUSTER)
    aws.client("ec2").stop_instances(InstanceIds=[head["InstanceId"]])
    assert cli.main([command, str(cluster_yaml)]) == 1
    assert f"no running head for cluster {CLUSTER}" in capsys.readouterr().err


def test_main_down_without_a_vast_key_cleans_aws_warns_and_exits_1(running_cluster, aws, cluster_yaml, monkeypatch, capsys):
    monkeypatch.delenv("VAST_API_KEY")
    assert cli.main(["down", str(cluster_yaml)]) == 1
    out = capsys.readouterr().out
    assert "not swept" in out and f"`vastai show instances` and destroy those with label {LABEL}" in out
    assert out.endswith("left: vast instances (not checked)\n") and what_is_left(aws) == []


def test_main_down_with_a_failing_vast_api_cleans_aws_and_a_second_down_finishes(running_cluster, aws, home, cluster_yaml, monkeypatch, capsys):
    class FailingVast(FakeVast):
        def list_instances(self):
            raise VastError("GET /instances/: HTTP 401: the body of the answer", status=401)
    raw = json.loads(json.dumps(CLUSTER_YAML))  # the state file has the region of the cluster, also after an edit of the YAML
    raw["available_node_types"]["head"]["node_config"]["region"] = "eu-central-1"
    cluster_yaml.write_text(yaml.safe_dump(raw))
    regions = []
    monkeypatch.setattr(boto3, "Session", lambda region_name: regions.append(region_name) or aws)
    monkeypatch.setattr(commands, "VastClient", lambda key: FailingVast())
    assert cli.main(["down", str(cluster_yaml)]) == 1
    out = capsys.readouterr().out.splitlines()
    assert what_is_left(aws) == [] and regions == [REGION]
    assert out[-2] == "left: vast instances (not checked)"
    assert out[-1].startswith("vast cleanup failed (HTTP 401)") and "run `ray-vast down` again" in out[-1]
    assert "the body of the answer" not in "\n".join(out)

    vast = FakeVast([{"id": 1, "label": LABEL}])  # the key is good; the state files are gone
    monkeypatch.setattr(commands, "VastClient", lambda key: vast)
    assert cli.main(["down", str(cluster_yaml)]) == 0
    assert vast.instances == [] and capsys.readouterr().out.splitlines()[-1] == "left: nothing"


@pytest.mark.parametrize("failure, error, groups_deleted", [
    ("wait for the head", "AWS error: Waiter InstanceTerminated failed: Max attempts exceeded", False),
    ("no connection", 'AWS error: Could not connect to the endpoint URL: "https://iam.example"', True),
    ("check at the end", "AWS error Throttling: slow down", True)])
def test_main_down_with_an_aws_error_still_sweeps_vast_and_reports_both(running_cluster, aws, home, cluster_yaml, monkeypatch, capsys,
                                                                       failure, error, groups_deleted):
    class LateVast(FakeVast):
        lists = 0

        def list_instances(self):
            self.lists += 1
            if self.lists == 2:  # the head rented it after the first sweep
                self.instances.append({"id": 9, "label": LABEL})
            if self.lists > 4:
                raise VastError("GET /instances/: HTTP 503", status=503)
            return super().list_instances()

    vast = LateVast()
    monkeypatch.setattr(commands, "VastClient", lambda key: vast)
    if failure == "wait for the head":
        def wait(self, **kwargs):
            raise botocore.exceptions.WaiterError("InstanceTerminated", "Max attempts exceeded", {})
        monkeypatch.setattr(botocore.waiter.Waiter, "wait", wait)
    elif failure == "no connection":
        def no_connection(**kwargs):
            raise botocore.exceptions.EndpointConnectionError(endpoint_url="https://iam.example")
        aws.events.register("before-call.iam.DeleteRole", no_connection)
    else:
        aws.events.register("before-call.iam.GetRole", aws_error("Throttling", "slow down"))
    assert cli.main(["down", str(cluster_yaml)]) == 1
    captured = capsys.readouterr()
    assert vast.instances == []
    assert captured.out.splitlines()[-2] == "left: AWS resources (not checked)"
    assert captured.out.splitlines()[-1].startswith("AWS cleanup failed") and "run `ray-vast down` again" in captured.out.splitlines()[-1]
    assert captured.err == f"ray-vast down: {error}\n"
    assert (aws.client("ec2").describe_security_groups(Filters=[{"Name": "group-name", "Values": [f"{NAME}-*"]}])["SecurityGroups"] == []) == groups_deleted
    assert (home / ".ray-vast" / f"{CLUSTER}.json").exists()  # the state files stay for the next `down`


# --- the credentials --------------------------------------------------------------------------------------------------------

def test_dot_env_sets_the_keys_that_the_environment_does_not_have(monkeypatch, tmp_path, cluster_yaml):
    seen = {}
    monkeypatch.setattr(os, "environ", {k: v for k, v in os.environ.items() if not k.startswith("AWS_")} | {"VAST_API_KEY": "from-env"})
    monkeypatch.setattr(commands, "run", lambda args: seen.update(os.environ) or 0)
    (tmp_path / ".env").write_text("# my keys\nAWS_ACCESS_KEY_ID=AKIAEXAMPLE\nAWS_SECRET_ACCESS_KEY='s3cret=x'\n\n"
                                   "export DOCKER_LOGIN=\"-u me\"\nVAST_API_KEY=from-file\n")
    assert cli.main(["down", str(cluster_yaml)]) == 0
    assert (seen["AWS_ACCESS_KEY_ID"], seen["AWS_SECRET_ACCESS_KEY"]) == ("AKIAEXAMPLE", "s3cret=x")
    assert (seen["DOCKER_LOGIN"], seen["VAST_API_KEY"]) == ("-u me", "from-env")


def test_the_vast_key_comes_from_the_file_of_the_vastai_cli_or_the_error_names_dot_env(home, monkeypatch):
    monkeypatch.delenv("VAST_API_KEY")
    with pytest.raises(commands.CliError, match=r"VAST_API_KEY in \.env"):
        commands._read_vast_key()
    (home / ".config" / "vastai").mkdir(parents=True)
    (home / ".config" / "vastai" / "vast_api_key").write_text("key-in-the-file\n")
    assert commands._read_vast_key() == "key-in-the-file"


@pytest.mark.parametrize("profile, message", [
    ("bogus", "the AWS profile 'bogus' (AWS_PROFILE) does not exist"),
    (None, "no AWS credentials. Put AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY in .env")])
def test_main_without_usable_aws_credentials_prints_one_line(home, tmp_path, monkeypatch, cluster_yaml, capsys, profile, message):
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
        monkeypatch.delenv(name, raising=False)
    for name in ("AWS_CONFIG_FILE", "AWS_SHARED_CREDENTIALS_FILE"):
        monkeypatch.setenv(name, str(tmp_path / "none"))
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    if profile:
        monkeypatch.setenv("AWS_PROFILE", profile)
    assert cli.main(["down", str(cluster_yaml)]) == 1
    assert capsys.readouterr().err == f"ray-vast down: {message}\n"


# --- where the head image gets ray-vast: `--wheel` > the source tree > PyPI ------------------------------------------------

def test_main_up_from_an_installed_package_installs_its_own_version_from_pypi(fake_ssh, cluster_yaml, installed, capsys):
    assert cli.main(["up", str(cluster_yaml)]) == 0
    pin = f"ray-vast=={importlib.metadata.version('ray-vast')}"  # the installed package's own version
    assert fake_ssh.stdin_of("/Dockerfile").splitlines() == [
        f"FROM {CLUSTER_YAML['provider']['image']}", f"RUN pip install --no-cache-dir {pin}"]
    assert [c for c in fake_ssh.calls if c[0] == "copy"] == [] and pin in capsys.readouterr().out.splitlines()[0]


def test_main_up_with_a_wheel_copies_it_and_says_so(fake_ssh, cluster_yaml, wheel, capsys):
    assert main_up(cluster_yaml, wheel) == 0
    assert [c[2] for c in fake_ssh.calls if c[0] == "copy"] == [f"{WORK}/build/{wheel.name}"]
    assert f"COPY {wheel.name} " in fake_ssh.stdin_of("/Dockerfile") and str(wheel) in capsys.readouterr().out.splitlines()[0]


@pytest.mark.parametrize("hangs", [False, True])
def test_main_up_in_a_source_tree_builds_the_wheel_there_and_says_so(aws, fake_ssh, cluster_yaml, monkeypatch, capsys, hangs):
    def fake_build(argv, **kwargs):
        assert str(commands.SOURCE_TREE) in capsys.readouterr().out  # printed before the build, which can be slow
        if hangs:
            raise subprocess.TimeoutExpired(argv, kwargs["timeout"])
        (Path(argv[argv.index("--outdir") + 1]) / "ray_vast-9.9.9-py3-none-any.whl").write_bytes(b"wheel")
        return subprocess.CompletedProcess(argv, 0)
    monkeypatch.setattr(subprocess, "run", fake_build)
    assert cli.main(["up", str(cluster_yaml)]) == (1 if hangs else 0)
    if hangs:
        assert "timed out after 600 s" in capsys.readouterr().err and what_is_left(aws) == []
    else:
        assert "COPY ray_vast-9.9.9-py3-none-any.whl " in fake_ssh.stdin_of("/Dockerfile")


# --- a private image: the registry login ---------------------------------------------------------------------------------

REGISTRY_TOKEN = "hush-registry-token-0123456789"
IMAGE_LOGIN = f"-u me -p {REGISTRY_TOKEN} ghcr.io"
PRIVATE_YAML = with_provider(image_login_env="DOCKER_LOGIN")


@pytest.mark.parametrize("value", [None, REGISTRY_TOKEN, "-u AWS -p  hush.dkr.ecr.us-west-2.amazonaws.com"])  # the `aws` command for the token failed
def test_main_up_without_a_usable_image_login_names_the_field_and_creates_nothing(aws, fake_ssh, cluster_yaml, wheel, capsys, monkeypatch, value):
    if value is None:
        monkeypatch.delenv("DOCKER_LOGIN", raising=False)
    else:
        monkeypatch.setenv("DOCKER_LOGIN", value)
    assert main_up(cluster_yaml, wheel, PRIVATE_YAML) == 1
    out, err = capsys.readouterr()
    assert "provider.image_login_env" in err and "-u <user> -p <token> <registry>" in err and err.count("\n") == 1
    assert "DOCKER_LOGIN" not in out + err and "hush" not in out + err  # a user can put the token into the field by mistake
    assert what_is_left(aws) == [] and fake_ssh.calls == []


def test_main_up_logs_in_before_the_build_and_keeps_the_login_for_the_provider(fake_ssh, home, cluster_yaml, wheel, capsys, monkeypatch):
    monkeypatch.setenv("DOCKER_LOGIN", IMAGE_LOGIN)
    assert main_up(cluster_yaml, wheel, PRIVATE_YAML) == 0
    login, build = fake_ssh.index(" login "), fake_ssh.index("docker build")
    write, start = fake_ssh.index("/secrets/image_login"), fake_ssh.index("docker run -d")
    assert login < build and write < start
    assert fake_ssh.commands[login] == "sudo docker login -u me --password-stdin ghcr.io" and fake_ssh.calls[login][3] == REGISTRY_TOKEN
    assert fake_ssh.commands[write].startswith("umask 077") and fake_ssh.calls[write][3] == IMAGE_LOGIN
    config = fake_ssh.stdin_of("/cluster.yaml")
    assert yaml.safe_load(config)["provider"]["image_login_env"] == "DOCKER_LOGIN"
    state = (home / ".ray-vast" / f"{CLUSTER}.json").read_text()
    assert "hush" not in "\n".join([*fake_ssh.commands, *capsys.readouterr(), state, config])


def test_the_user_and_the_registry_stay_one_word_each_in_the_login_command(up, run_line, monkeypatch):
    user, registry = "me;id$(id)", "ghcr.io;id$(id)"
    monkeypatch.setenv("DOCKER_LOGIN", f"-u {user} -p {REGISTRY_TOKEN} {registry}")
    ssh = up(PRIVATE_YAML)
    done = run_line(ssh.commands[ssh.index(" login ")], sudo="printf '%s\\n' \"$@\"")
    assert done.stdout.splitlines() == ["docker", "login", "-u", user, "--password-stdin", registry]


@pytest.mark.parametrize("step, message, reason, shown", [
    (" login ", "the login to the registry ghcr.io as the user me failed", "Error response from daemon: denied", "daemon: denied"),
    (" login ", "the login to the registry ghcr.io as the user me failed", f"bad password {REGISTRY_TOKEN}", "<hidden"),
    ("docker pull", "Prometheus", "toomanyrequests: rate limit", "toomanyrequests: rate limit"),
    ("docker build", f"while installing ray-vast=={importlib.metadata.version('ray-vast')} from PyPI", "No matching distribution", "No matching distribution"),
])
def test_main_up_with_a_failed_image_step_stops_with_the_reason_and_the_down_hint(fake_ssh, cluster_yaml, installed, capsys, monkeypatch,
                                                                                step, message, reason, shown):
    monkeypatch.setenv("DOCKER_LOGIN", IMAGE_LOGIN)
    cluster_yaml.write_text(yaml.safe_dump(with_provider(image_login_env="DOCKER_LOGIN", metrics=True)))
    fake_ssh.fail_on, fake_ssh.reason = step, reason
    assert cli.main(["up", str(cluster_yaml)]) == 1
    out, err = capsys.readouterr()
    assert message in err and shown in err and "hush" not in out + err
    assert f"Run `ray-vast down {cluster_yaml}` to remove what was created." in err
    assert step in fake_ssh.commands[-1]  # no later step


# --- provider.metrics: Prometheus and Grafana on the head -----------------------------------------------------------------

def test_up_with_metrics_starts_prometheus_and_grafana_on_localhost_with_limits(up):
    ssh = up(with_provider(metrics=True))
    _, head_env, head_volumes = docker_run(ssh, "ray-vast-head")
    prometheus, prometheus_env, prometheus_volumes = docker_run(ssh, "ray-vast-prometheus")
    grafana, grafana_env, grafana_volumes = docker_run(ssh, "ray-vast-grafana")
    # On the host network only the listen address keeps a server private: the security groups let worker IPs reach all TCP ports.
    assert "--web.listen-address=127.0.0.1:9090" in prometheus and grafana_env["GF_SERVER_HTTP_ADDR"] == "127.0.0.1"
    # A website that points its own name to 127.0.0.1 (DNS rebinding) must not read the metrics through the tunnel.
    assert grafana_env["GF_SERVER_DOMAIN"] == "127.0.0.1" and grafana_env["GF_SERVER_ENFORCE_DOMAIN"] == "true"
    assert grafana_env["GF_AUTH_DISABLE_LOGIN_FORM"] == "true" and grafana_env["GF_AUTH_BASIC_ENABLED"] == "false"
    # Grafana downloads the newest version of about 10 plugins at each start by default: code that the pinned image does not pin.
    assert grafana_env["GF_PLUGINS_PREINSTALL_DISABLED"] == "true"
    # A hostile worker can send endless new series: without limits, Prometheus takes the memory and the disk of the Ray head.
    for words in (prometheus, grafana):
        assert "--memory 1g --memory-swap 1g" in " ".join(words)
    assert any(w.startswith("--storage.tsdb.retention.size=") for w in prometheus)
    [job] = yaml.safe_load(ssh.stdin_of("/prometheus.yml"))["scrape_configs"]
    assert {"body_size_limit", "sample_limit", "label_limit"} <= set(job) and job["follow_redirects"] is False
    # With the default (5 min), the charts of a new worker start minutes late.
    assert job["file_sd_configs"][0]["refresh_interval"] == "15s"
    # The two containers see the files of Ray and the Prometheus config, read-only, and no secret.
    assert grafana_volumes == [f"{WORK}/tmp-ray:/tmp/ray:ro"] and prometheus_env == {}
    assert prometheus_volumes == [f"{WORK}/tmp-ray:/tmp/ray:ro", f"{WORK}/prometheus.yml:/etc/prometheus/prometheus.yml:ro"]

    # Ray writes the targets and the dashboards into the shared directory, and sends the browser to the tunnel. The user of the
    # image can have another uid than the user of the head host, so the directory is open like /tmp.
    assert head_volumes == [*HEAD_VOLUMES, f"{WORK}/tmp-ray:/tmp/ray"]
    assert head_env["RAY_PROMETHEUS_HOST"] == "http://127.0.0.1:9090"
    # The metrics ports have no TLS, so no setting may give the token to Prometheus. Ray refuses it without this variable.
    assert head_env["RAY_AUTH_SKIP_METRICS"] == "1"
    assert set(job) == {"job_name", "body_size_limit", "sample_limit", "label_limit", "follow_redirects", "file_sd_configs", "relabel_configs"}
    assert head_env["RAY_GRAFANA_HOST"] == head_env["RAY_GRAFANA_IFRAME_HOST"] == "http://127.0.0.1:3000"
    order = [ssh.index(part) for part in ("docker pull", "docker build", f"mkdir -m 1777 {WORK}/tmp-ray", "--name ray-vast-head", "ray status",
                                          f"cat > {WORK}/prometheus.yml", "--name ray-vast-prometheus")]
    assert order == sorted(order) and ssh.timeouts[ssh.commands[order[0]]] == 1800


@pytest.mark.slow  # runs promtool in the Prometheus image
@pytest.mark.skipif(shutil.which("docker") is None, reason="needs Docker")
def test_prometheus_accepts_the_config_and_scrapes_the_head_on_localhost_and_a_worker_on_its_public_ip(up, tmp_path):
    ssh = up(with_provider(metrics=True))
    head_ip = json.loads((tmp_path / "state" / f"{CLUSTER}.json").read_text())["head_ip"]
    # A worker IP that differs from the head IP only where the regex has dots: an unescaped dot would match it.
    worker = head_ip.replace(".", "1") + ":40002"
    (tmp_path / "prometheus.yml").write_text(ssh.stdin_of("/prometheus.yml"))
    (tmp_path / "targets.json").write_text(json.dumps([
        {"labels": {"job": "ray"}, "targets": [f"{head_ip}:6382", f"{head_ip}:44217", worker]}]))

    def promtool(*args):
        return subprocess.run(["docker", "run", "--rm", "--network", "none", "--entrypoint", "promtool",
                               "-v", f"{tmp_path}/prometheus.yml:/etc/prometheus/prometheus.yml:ro",
                               "-v", f"{tmp_path}/targets.json:/tmp/ray/prom_metrics_service_discovery.json:ro",
                               commands.PROMETHEUS_IMAGE, "check", *args], capture_output=True, text=True, timeout=280, check=False)
    checked = promtool("config", "/etc/prometheus/prometheus.yml")
    assert checked.returncode == 0, checked.stdout + checked.stderr
    found = promtool("service-discovery", "--timeout=5s", "/etc/prometheus/prometheus.yml", "ray")
    assert found.returncode == 0, found.stderr
    scraped = {t["labels"]["__address__"]: t["labels"]["instance"] for t in json.loads(found.stdout)}
    assert scraped == {"127.0.0.1:6382": f"{head_ip}:6382", "127.0.0.1:44217": f"{head_ip}:44217", worker: worker}
