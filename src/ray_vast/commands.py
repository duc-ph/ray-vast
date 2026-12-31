"""The work of the `ray-vast` commands : `up`, `down`, `attach`, `dashboard`. `cli.py` parses the
arguments and calls `run`; the split keeps `ray-vast --help` free of boto3, yaml and the other dependencies.

`up` makes, in this order: the boundary policy (once for each AWS account, when it is missing), an IAM role, 5 security groups, the role's policy, an instance profile, and the EC2 head
(all tagged `ray-vast-cluster=<name>`). On the head it builds a derived image (`provider.image` plus ray-vast), makes the secrets inside a container, and starts the Ray head as the main process of a container.
`down` finds everything by tag or by name, so it works when `up` failed half way, when the head is gone, and
when `~/.ray-vast/<cluster>.json` is missing.

Decisions:
- The derived image gets ray-vast from, in this order: `--wheel FILE` (copied to the head); the source tree, when
  the CLI runs from a git checkout (`python -m build` on the laptop, for development); else `ray-vast==<this CLI's
  version>` from PyPI. Without `--wheel`, the head runs the same code as the CLI.
"""
import json
import os
import re
import shlex
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

import boto3
import botocore.exceptions
import yaml
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ed25519

from . import __version__
from . import config as config_module
from .aws_sg import ec2_client_config
from .vast_api import VastClient, VastError, label, parse_image_login, redact, sweep

TAG_KEY = "ray-vast-cluster"
SECURITY_GROUPS = 5
BUILD_TIMEOUT = 600  # seconds for `python -m build` on the laptop
HEAD_IMAGE_TIMEOUT = 1800  # seconds for one step on the head that pulls images: `docker build`, or the metrics images
SOURCE_TREE = Path(__file__).resolve().parents[2]  # holds pyproject.toml when ray-vast runs from a git checkout
TESTED_RAY_VERSIONS = ("2.61",)
UBUNTU_OWNER = "099720109477"
UBUNTU_AMI_NAME = "ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*"
SSH_USER = "ubuntu"
# Not for `attach`: there the ssh config of the user decides, for example to use private git repositories from the head.
NO_FORWARDING = ("-o", "ForwardAgent=no", "-o", "ForwardX11=no")
CONTAINER = "ray-vast-head"
# Only for `provider.metrics: true`. Pinned by digest, because the owner of an image can move a tag.
PROMETHEUS_IMAGE = "prom/prometheus:v3.17.0@sha256:a6f2ddb4d32d78318cb4b13444db5bc15121785be19b74599ae1067a9a20761c"
GRAFANA_IMAGE = "grafana/grafana:13.4.1@sha256:5733544633c2af3000acf7cb689848aaa9a87f8562d15e3f27b3f0f1341263a7"
PROMETHEUS_URL, GRAFANA_URL = "http://127.0.0.1:9090", "http://127.0.0.1:3000"
HEAD_PORTS = {  # fixed Ray ports on the head
    "node-manager-port": 6380, "object-manager-port": 6381, "metrics-export-port": 6382,
    "dashboard-agent-grpc-port": 6383, "dashboard-agent-listen-port": 6384, "runtime-env-agent-port": 6385,
    "min-worker-port": 10002, "max-worker-port": 10100,
}
JOB_PORT, RUNTIME_ENV_PORT = 6384, 6385
LIVE_STATES = ["pending", "running", "stopping", "stopped", "shutting-down"]
NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,39}$")
# AWS gives no own error code for an instance profile that has not propagated yet: RunInstances answers with the generic
# `InvalidParameterValue` and this text in the message ("Invalid IAM Instance Profile name/ARN"). Match on the text.
PROFILE_NOT_READY = "Invalid IAM Instance Profile"
BOUNDARY_POLICY = "ray-vast-head-boundary"  # the permissions boundary of every head role, shared by all clusters
BOUNDARY_DOCS = "https://duc-ph.github.io/ray-vast/reference/iam/#the-boundary-policy"
BOOT_SCRIPT = """set -e
export DEBIAN_FRONTEND=noninteractive
apt-get update
apt-get install -y docker.io
systemctl enable --now docker
"""
DOCKERFILE = """FROM {image}
COPY {wheel} /tmp/{wheel}
RUN pip install --no-cache-dir /tmp/{wheel}
"""
DOCKERFILE_PYPI = """FROM {image}
RUN pip install --no-cache-dir {requirement}
"""
# Prints one line `RAYVAST_IMAGE_INFO <Ray version> <shim path>` inside the derived image. `up` keeps the image's
# ENTRYPOINT (NVIDIA's prepares CUDA), and an ENTRYPOINT can print to stdout first, so `up` reads only the marker line.
IMAGE_INFO_MARKER = "RAYVAST_IMAGE_INFO"
IMAGE_INFO = (f"import os, ray, ray_vast; print({IMAGE_INFO_MARKER!r}, ray.__version__, "
              "os.path.join(os.path.dirname(ray_vast.__file__), 'shim', 'librayvast_shim.so'))")


class CliError(Exception):
    """A failure with a message for the user (no traceback)."""


class SshError(CliError):
    pass


class Ssh:
    """`ssh` and `scp` as subprocesses. A fake with the same methods stands in for it in unit tests."""

    def __init__(self, key_file, known_hosts):
        self._options = ["-i", str(key_file), "-o", "IdentitiesOnly=yes", "-o", "StrictHostKeyChecking=yes",
                         "-o", f"UserKnownHostsFile={known_hosts}", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=15"]

    def run(self, ip, command, stdin=None, timeout=900):
        """Run `command` on the head and return its stdout. The command line must hold no secret; secrets go in `stdin`."""
        try:
            done = subprocess.run(["ssh", *self._options, *NO_FORWARDING, f"{SSH_USER}@{ip}", command], input=stdin, capture_output=True,
                                  text=True, timeout=timeout, check=False)
        except subprocess.TimeoutExpired:
            raise SshError(f"ssh {ip}: timed out after {timeout} s: {command[:120]}") from None
        if done.returncode != 0:
            raise SshError(f"ssh {ip}: exit {done.returncode}: {command[:120]}\n{done.stderr[-600:]}")
        return done.stdout

    def copy(self, ip, local, remote):
        done = subprocess.run(["scp", *self._options, *NO_FORWARDING, str(local), f"{SSH_USER}@{ip}:{remote}"], capture_output=True,
                              text=True, timeout=300, check=False)
        if done.returncode != 0:
            raise SshError(f"scp to {ip}: exit {done.returncode}\n{done.stderr[-600:]}")

    def interactive(self, ip, *args):
        return subprocess.call(["ssh", *self._options, *args, f"{SSH_USER}@{ip}"])


def _clients(session, region):
    cfg = ec2_client_config()
    return session.client("ec2", region_name=region, config=cfg), session.client("iam", config=cfg)


def _head_instances(ec2, cluster):
    reservations = ec2.describe_instances(Filters=[
        {"Name": f"tag:{TAG_KEY}", "Values": [cluster]}, {"Name": "instance-state-name", "Values": LIVE_STATES}])["Reservations"]
    return [i for r in reservations for i in r["Instances"]]


def _our_groups(ec2, cluster):
    """Security groups of the cluster: by name AND tag, so a same-named group of someone else is never touched."""
    return ec2.describe_security_groups(Filters=[
        {"Name": "group-name", "Values": [f"ray-vast-{cluster}-{i}" for i in range(SECURITY_GROUPS)]},
        {"Name": f"tag:{TAG_KEY}", "Values": [cluster]}])["SecurityGroups"]


def _our_key_pairs(ec2, cluster):
    """The key pair of the cluster: by name AND tag, as for the security groups."""
    return ec2.describe_key_pairs(Filters=[
        {"Name": "key-name", "Values": [f"ray-vast-{cluster}"]}, {"Name": f"tag:{TAG_KEY}", "Values": [cluster]}])["KeyPairs"]


def _key_file(state_dir, cluster):
    """The private SSH key of the head, which `up` writes and `down` deletes."""
    return Path(state_dir) / cluster / "ssh_key.pem"


def _read_vast_key():
    """The vast key: VAST_API_KEY (the environment or `.env`, which `cli.main` loads), then the file of the vastai CLI."""
    key = os.environ.get("VAST_API_KEY")
    if not key:
        path = Path.home() / ".config" / "vastai" / "vast_api_key"
        if not path.exists():
            raise CliError("no vast key: put VAST_API_KEY in .env in the current directory, or set VAST_API_KEY")
        key = path.read_text()
    return key.strip()


def up(config_path, raw_config, session, ssh, *, wheel=None, vast_key, operator_ip, state_dir, sleep=time.sleep, out=print):
    """`raw_config` is the YAML of `config_path`, which `run` has read and checked (cluster name, old fields)."""
    try:
        config, warnings = config_module.bootstrap_config(raw_config)
    except ValueError as e:  # a field check failed: a user error, so one line and no traceback
        raise CliError(f"{config_path}: {e}") from None
    cluster, provider = config["cluster_name"], config["provider"]
    for field in ("vast_api_url", "port_a", "port_b"):  # for tests of the provider; the URL gets the full vast key
        if field in provider:
            raise CliError(f"{config_path}: provider.{field} is not a field of the cluster YAML")
    image_login = None
    if "image_login_env" in provider:  # the environment has the variables of `.env` too (`cli.main` loads it)
        image_login = os.environ.get(provider["image_login_env"], "").strip()
        try:
            login_user, registry_token, registry = parse_image_login(image_login)
        except ValueError:  # do not show the field's content: a user can put the token there by mistake
            raise CliError(f"{config_path}: provider.image_login_env: the variable that it names must be set, in .env or in the environment, "
                           "to a login of the form `-u <user> -p <token> <registry>` (the name and the value are not shown)") from None
    for warning in warnings:
        out(f"warning: {warning}")
    head_node_config = config["available_node_types"][config["head_node_type"]]["node_config"]
    region, name = head_node_config["region"], f"ray-vast-{cluster}"
    tags = [{"Key": TAG_KEY, "Value": cluster}, {"Key": "Name", "Value": name}]
    ec2, iam = _clients(session, region)
    if _head_instances(ec2, cluster) or (Path(state_dir) / f"{cluster}.json").exists():
        raise CliError(f"cluster {cluster} already exists; use `ray-vast down` first")
    account = session.client("sts", config=ec2_client_config()).get_caller_identity()["Account"]

    # 1. AWS resources. The head goes into the default VPC (no subnet or VPC is given to AWS), so check that it exists.
    if not ec2.describe_vpcs(Filters=[{"Name": "is-default", "Values": ["true"]}])["Vpcs"]:
        raise CliError(f"region {region} has no default VPC. Create it once with "
                       f"`aws ec2 create-default-vpc --region {region}`. Nothing was created.")
    # The boundary caps what the head role can ever do, also after a later change of its inline policy. All clusters of
    # the account share it, so `up` creates it when it is missing and `down` keeps it. A restricted user may not create
    # policies (AccessDenied); then an admin creates it once.
    boundary = f"arn:aws:iam::{account}:policy/{BOUNDARY_POLICY}"
    try:
        iam.create_policy(PolicyName=BOUNDARY_POLICY, Description="ray-vast: the permissions boundary of the head roles",
                          PolicyDocument=(Path(__file__).parent / "iam" / f"{BOUNDARY_POLICY}.json").read_text())
        created_boundary = True
    except botocore.exceptions.ClientError as e:
        if e.response["Error"]["Code"] not in ("EntityAlreadyExists", "AccessDenied"):
            raise
        created_boundary = False
    # The role comes first: if the user lacks IAM permissions or the boundary is missing, nothing else exists yet.
    for attempt in range(12):  # a new policy can take several seconds to be usable as a boundary
        try:
            iam.create_role(RoleName=name, Tags=tags, PermissionsBoundary=boundary, AssumeRolePolicyDocument=json.dumps({
                "Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Principal": {"Service": "ec2.amazonaws.com"}, "Action": "sts:AssumeRole"}]}))
            break
        except botocore.exceptions.ClientError as e:
            if e.response["Error"]["Code"] != "NoSuchEntity":
                raise
            if not created_boundary or attempt == 11:
                raise CliError(f"the IAM policy {BOUNDARY_POLICY} does not exist in AWS account {account}, and these credentials "
                               f"cannot create it. An admin creates it once: {BOUNDARY_DOCS}. Nothing was created.") from None
            sleep(5)
    state_file = Path(state_dir) / f"{cluster}.json"
    state_file.parent.mkdir(parents=True, exist_ok=True)
    state = {"cluster": cluster, "region": region}
    state_file.write_text(json.dumps(state, indent=2))
    # The SSH key of the head: one EC2 key pair for each cluster. Its private key exists only in this file.
    private_key = ec2.create_key_pair(KeyName=name, KeyType="ed25519", TagSpecifications=[
        {"ResourceType": "key-pair", "Tags": tags}])["KeyMaterial"]
    key_file = _key_file(state_dir, cluster)
    key_file.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    key_file.parent.chmod(0o700)
    key_file.unlink(missing_ok=True)  # O_EXCL makes the mode apply to a fresh file
    with os.fdopen(os.open(key_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as f:
        f.write(private_key)
    # 5 groups: the AWS default limit for one network interface. Worker IP rules fill them in order.
    group_ids = [ec2.create_security_group(GroupName=f"{name}-{i}", Description=f"ray-vast head {cluster}", TagSpecifications=[
        {"ResourceType": "security-group", "Tags": tags}])["GroupId"] for i in range(SECURITY_GROUPS)]
    ec2.authorize_security_group_ingress(GroupId=group_ids[0], IpPermissions=[{
        "IpProtocol": "tcp", "FromPort": 22, "ToPort": 22, "IpRanges": [{"CidrIp": f"{operator_ip}/32", "Description": "operator ssh"}]}])
    iam.put_role_policy(RoleName=name, PolicyName="head", PolicyDocument=json.dumps({"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": ["ec2:DescribeSecurityGroups", "ec2:DescribeInstances"], "Resource": "*"},
        {"Effect": "Allow", "Action": ["ec2:AuthorizeSecurityGroupIngress", "ec2:RevokeSecurityGroupIngress"],
         "Resource": [f"arn:aws:ec2:{region}:{account}:security-group/{g}" for g in group_ids]}]}))
    iam.create_instance_profile(InstanceProfileName=name, Tags=tags)
    iam.add_role_to_instance_profile(InstanceProfileName=name, RoleName=name)

    images = ec2.describe_images(Owners=[UBUNTU_OWNER], Filters=[
        {"Name": "name", "Values": [UBUNTU_AMI_NAME]}, {"Name": "state", "Values": ["available"]}])["Images"]
    if not images:
        raise CliError("no Ubuntu 24.04 amd64 image found")
    ami = max(images, key=lambda i: i["CreationDate"])["ImageId"]
    # The SSH host key of the head, so that the first connection, which carries the vast key, reaches the head and no other
    # machine. Only the AWS account of the user and trusted code on the head can read the user data.
    host_key = ed25519.Ed25519PrivateKey.generate()
    host_public_key = host_key.public_key().public_bytes(serialization.Encoding.OpenSSH, serialization.PublicFormat.OpenSSH).decode()
    user_data = "#cloud-config\n" + yaml.safe_dump({
        "ssh_keys": {
            "ed25519_private": host_key.private_bytes(
                serialization.Encoding.PEM, serialization.PrivateFormat.OpenSSH, serialization.NoEncryption()).decode(),
            "ed25519_public": host_public_key},
        "runcmd": [["bash", "-c", BOOT_SCRIPT]]})
    # `*`: the file is only for this head, whose IP is not known yet and changes when EC2 stops and starts it.
    (Path(state_dir) / f"{cluster}.known_hosts").write_text(f"* {host_public_key}\n")
    for attempt in range(12):  # a new instance profile can take several seconds to be usable
        try:
            launched = ec2.run_instances(
                ImageId=ami, InstanceType=head_node_config["instance_type"], MinCount=1, MaxCount=1, KeyName=name,
                SecurityGroupIds=group_ids, IamInstanceProfile={"Name": name}, UserData=user_data,
                MetadataOptions={"HttpTokens": "required", "HttpEndpoint": "enabled"},
                BlockDeviceMappings=[{"DeviceName": "/dev/sda1", "Ebs": {"VolumeSize": 60, "VolumeType": "gp3", "DeleteOnTermination": True}}],
                TagSpecifications=[{"ResourceType": rt, "Tags": tags} for rt in ("instance", "volume")])
            break
        except botocore.exceptions.ClientError as e:
            if e.response["Error"]["Code"] != "InvalidParameterValue" or PROFILE_NOT_READY not in e.response["Error"].get("Message", "") or attempt == 11:
                raise
            sleep(5)
    instance_id = launched["Instances"][0]["InstanceId"]
    out(f"head instance {instance_id} starting")
    ec2.get_waiter("instance_running").wait(InstanceIds=[instance_id])
    instance = ec2.describe_instances(InstanceIds=[instance_id])["Reservations"][0]["Instances"][0]
    head_ip, private_ip = instance["PublicIpAddress"], instance["PrivateIpAddress"]
    out(f"head IP {head_ip}")
    state.update(head_instance_id=instance_id, head_ip=head_ip, security_group_ids=group_ids, role_name=name, instance_profile_name=name)
    state_file.write_text(json.dumps(state, indent=2))

    # 2. On the head: wait for SSH and Docker. `cloud-init status --wait` returns when cloud-init has ended. Its exit
    # code 2 means "done, with recoverable errors", so only `docker info` decides that the head is ready.
    out("waiting for the head to boot")
    for attempt in range(60):
        try:
            ssh.run(head_ip, "cloud-init status --wait >/dev/null; sudo docker info >/dev/null", timeout=600)
            break
        except SshError:
            if attempt == 59:
                raise
            sleep(5)

    # 3. Derived image: provider.image + ray-vast (the wheel, or this CLI's own version from PyPI).
    # Read the Ray version and the shim path from it.
    work = f"/home/{SSH_USER}/{name}"
    secrets, build, head_config_dir, image_tag = f"{work}/secrets", f"{work}/build", f"{work}/config", f"{name}:head"
    ssh.run(head_ip, f"mkdir -p -m 700 {secrets} {build} {head_config_dir}")
    if wheel:
        ssh.copy(head_ip, wheel, f"{build}/{wheel.name}")
        dockerfile = DOCKERFILE.format(image=provider["image"], wheel=wheel.name)
    else:
        dockerfile = DOCKERFILE_PYPI.format(image=provider["image"], requirement=f"ray-vast=={__version__}")
    ssh.run(head_ip, f"cat > {build}/Dockerfile", stdin=dockerfile)
    if image_login:  # `docker build` is the last step that pulls: the later steps use the images on the head
        try:
            ssh.run(head_ip, f"sudo docker login -u {shlex.quote(login_user)} --password-stdin {shlex.quote(registry)}",
                    stdin=registry_token, timeout=120)
        except SshError as e:
            raise CliError(f"the login to the registry {registry} as the user {login_user} failed; see the reason below. "
                           f"Run `ray-vast down {config_path}` to remove what was created.\n{redact(str(e), [registry_token])}") from None
    if provider["metrics"]:
        out("pulling Prometheus and Grafana")
        try:
            ssh.run(head_ip, f"sudo docker pull -q {PROMETHEUS_IMAGE} && sudo docker pull -q {GRAFANA_IMAGE}", timeout=HEAD_IMAGE_TIMEOUT)
        except SshError as e:
            raise CliError(f"the pull of the Prometheus and Grafana images (provider.metrics) failed; see the reason below. "
                           f"Run `ray-vast down {config_path}` to remove what was created.\n{e}") from None
    out(f"pulling {provider['image']} and building the head image (a large image can take many minutes; "
        f"the limit is {HEAD_IMAGE_TIMEOUT // 60} minutes)")
    try:
        ssh.run(head_ip, f"sudo docker build -t {image_tag} {build}", timeout=HEAD_IMAGE_TIMEOUT)
    except SshError as e:
        if wheel:
            raise
        raise CliError(f"the head image build failed while installing ray-vast=={__version__} from PyPI; see the build "
                       f"output below. Run `ray-vast down {config_path}` to remove what was created.\n{e}") from None
    stdout = ssh.run(head_ip, f"sudo docker run --rm {image_tag} python -c {shlex.quote(IMAGE_INFO)}")
    info = [line.split() for line in stdout.splitlines() if line.startswith(IMAGE_INFO_MARKER + " ")]
    if len(info) != 1 or len(info[0]) != 3:
        raise CliError(f"the image check printed no single `{IMAGE_INFO_MARKER} <ray version> <shim path>` line; "
                       f"its stdout ends with: {stdout[-300:]!r}")
    _, ray_version, shim_path = info[0]
    if not ray_version.startswith(tuple(v + "." for v in TESTED_RAY_VERSIONS)):
        out(f"warning: the image has Ray {ray_version}; ray-vast is tested with {', '.join(TESTED_RAY_VERSIONS)}")

    # 4. Config and secrets on the head. The CA key is made inside a container and never leaves the head.
    # `region` and `image_size_gb` are for the provider on the head only; they are not fields of the user's YAML.
    head_provider = {**provider, "head_ip": head_ip, "secrets_dir": secrets, "security_group_ids": group_ids, "region": region}
    # The build pulled provider.image; its size sets the workers' pull time limit.
    size_bytes = ssh.run(head_ip, f"sudo docker image inspect --format '{{{{.Size}}}}' {shlex.quote(provider['image'])}").strip()
    if size_bytes.isdigit():
        head_provider["image_size_gb"] = -(-int(size_bytes) // 10**9)
    head_config = {**config, "provider": head_provider}
    ssh.run(head_ip, f"cat > {head_config_dir}/cluster.yaml", stdin=yaml.safe_dump(head_config))
    ssh.run(head_ip, f"umask 077 && cat > {secrets}/vast_api_key", stdin=vast_key)
    if image_login:  # the provider sends it to vast with each rental
        ssh.run(head_ip, f"umask 077 && cat > {secrets}/image_login", stdin=image_login)
    ssh.run(head_ip, f"sudo docker run --rm -v {secrets}:{secrets} {image_tag} python -c "
                     + shlex.quote(f"from ray_vast import pki; pki.write_head_files({secrets!r}, {head_ip!r})"))

    # 5. The head: `ray start --head --block` is the main process, with no restart policy (no self-healing):
    # if Ray's monitor dies, Ray stops the head, and the workers destroy themselves.
    env = {
        "RAY_enable_autoscaler_v2": "1", "RAY_CLOUD_INSTANCE_ID": "head", "RAY_NODE_TYPE_NAME": config["head_node_type"],
        "RAY_USE_TLS": "1", "RAY_TLS_SERVER_CERT": f"{secrets}/head.pem", "RAY_TLS_SERVER_KEY": f"{secrets}/head.key",
        "RAY_TLS_CA_CERT": f"{secrets}/ca.pem", "RAY_AUTH_MODE": "token", "RAY_AUTH_TOKEN_PATH": f"{secrets}/token",
        "LD_PRELOAD": shim_path, "RAYVAST_PUBLIC_IP": head_ip, "RAYVAST_PRIVATE_IP": private_ip,
        "RAYVAST_LOCALHOST_PORTS": f"{JOB_PORT},{RUNTIME_ENV_PORT}", "RAYVAST_AGENT_ROUTES": f"{work}/agent/routes",
    }
    # Not `work` itself: a job could then replace `tmp-ray` with a link to `/`, and the next start of Grafana would mount that.
    volumes = f"-v {head_config_dir}:{head_config_dir}:ro -v {secrets}:{secrets}:ro -v {work}/agent:{work}/agent"
    # Not in /tmp, where a job can clean up. Mode 777: the user of the image can have any uid, and agent_relay.py replaces the file.
    ssh.run(head_ip, f"mkdir -m 777 {work}/agent && echo 0 0 > {work}/agent/routes")
    if provider["metrics"]:
        # Ray writes the list of the scrape targets and the Grafana settings into /tmp/ray, with absolute paths. So the other
        # containers mount the directory at the same path. Mode 1777: the user of the image can have any uid.
        ssh.run(head_ip, f"mkdir -m 1777 {work}/tmp-ray")
        volumes += f" -v {work}/tmp-ray:/tmp/ray"
        # Ray's metrics ports have no TLS. So Prometheus must not send the token to them, and they must answer without it.
        env.update(RAY_AUTH_SKIP_METRICS="1", RAY_PROMETHEUS_HOST=PROMETHEUS_URL, RAY_GRAFANA_HOST=GRAFANA_URL,
                   RAY_GRAFANA_IFRAME_HOST=GRAFANA_URL)  # the browser uses this one, through the tunnel of `ray-vast dashboard`
    ray_start = ["ray", "start", "--head", "--block", f"--node-ip-address={head_ip}", "--port=6379", "--num-cpus=0",
                 "--dashboard-host=127.0.0.1", *(f"--{k}={v}" for k, v in HEAD_PORTS.items()), f"--autoscaling-config={head_config_dir}/cluster.yaml"]
    out("starting Ray on the head")
    ssh.run(head_ip, " ".join([
        f"sudo docker rm -f {CONTAINER} >/dev/null 2>&1;", "sudo docker run -d", f"--name {CONTAINER}", "--init",
        # shm for Ray's object store (30% of RAM; Docker's default is 64 MB): 0.3 x 1.1 of RAM, as Ray's launcher does.
        """"--shm-size=$(awk '/MemTotal/ {print int($2 * 0.33)}' /proc/meminfo)k\"""", "--network host", volumes,
        *(f"-e {k}={shlex.quote(v)}" for k, v in env.items()), image_tag, *map(shlex.quote, ray_start)]))

    # 6. Wait until Ray answers.
    for attempt in range(60):
        try:
            ssh.run(head_ip, f"sudo docker exec {CONTAINER} ray status", timeout=60)
            break
        except SshError:
            if attempt == 59:
                raise
            sleep(5)

    # 7. Prometheus and Grafana, on 127.0.0.1 only: the security groups let worker IPs reach every TCP port of the head.
    if provider["metrics"]:
        # Ray lists the head under its public IP, where the security groups block the scrape. So scrape it on 127.0.0.1.
        ssh.run(head_ip, f"cat > {work}/prometheus.yml", stdin=yaml.safe_dump({
            "global": {"scrape_interval": "15s"},
            "scrape_configs": [{
                "job_name": "ray",
                # A worker, or anyone on the path to it, controls the answer. A target over a limit is dropped. A busy Ray
                # node gives about 2 MB, 8000 samples and 7 labels.
                "body_size_limit": "20MB", "sample_limit": 50000, "label_limit": 30, "follow_redirects": False,
                # The file is a symlink into the session directory of Ray. Prometheus does not see a change behind a symlink:
                # it reads the file again only at this interval (default 5 min).
                "file_sd_configs": [{"files": ["/tmp/ray/prom_metrics_service_discovery.json"], "refresh_interval": "15s"}],
                "relabel_configs": [
                    {"source_labels": ["__address__"], "target_label": "instance"},
                    {"source_labels": ["__address__"], "regex": re.escape(head_ip) + r":(\d+)",
                     "target_label": "__address__", "replacement": "127.0.0.1:$1"}]}]}))
        grafana = "/tmp/ray/session_latest/metrics/grafana"
        grafana_env = {
            "GF_PATHS_CONFIG": f"{grafana}/grafana.ini", "GF_PATHS_PROVISIONING": f"{grafana}/provisioning",
            "GF_SERVER_HTTP_ADDR": "127.0.0.1",
            "GF_SERVER_DOMAIN": "127.0.0.1", "GF_SERVER_ENFORCE_DOMAIN": "true",  # against DNS rebinding by a website
            "GF_AUTH_DISABLE_LOGIN_FORM": "true", "GF_AUTH_BASIC_ENABLED": "false",
            # No calls to grafana.com.
            "GF_ANALYTICS_REPORTING_ENABLED": "false", "GF_ANALYTICS_CHECK_FOR_UPDATES": "false",
            "GF_ANALYTICS_CHECK_FOR_PLUGIN_UPDATES": "false", "GF_PLUGINS_PREINSTALL_DISABLED": "true",  # no plugin downloads
        }
        # The memory limits protect the Ray head: series that change at each scrape add up below the scrape limits. Docker
        # starts a killed container again.
        options = f"--network host --restart unless-stopped --memory 1g --memory-swap 1g -v {work}/tmp-ray:/tmp/ray:ro"
        ssh.run(head_ip, f"sudo docker run -d --name ray-vast-prometheus {options} "
                         f"-v {work}/prometheus.yml:/etc/prometheus/prometheus.yml:ro {PROMETHEUS_IMAGE} "
                         "--config.file=/etc/prometheus/prometheus.yml --storage.tsdb.path=/prometheus --web.listen-address=127.0.0.1:9090 "
                         "--storage.tsdb.retention.time=3d --storage.tsdb.retention.size=2GB")
        ssh.run(head_ip, " ".join([f"sudo docker run -d --name ray-vast-grafana {options}",
                                   *(f"-e {k}={v}" for k, v in grafana_env.items()), GRAFANA_IMAGE]))
    out(f"cluster {cluster} is up. Head IP {head_ip}.")
    out(f"  dashboard: ray-vast dashboard {config_path}   (then open http://127.0.0.1:8265)")
    if provider["metrics"]:  # `up` does not wait for Grafana
        out("  charts:    in the dashboard, about a minute from now")
    out(f"  shell:     ray-vast attach {config_path}")
    return head_ip


def _remove_aws(ec2, iam, cluster, head_ids, sleep, out):
    """Wait until the head is terminated, then delete the other AWS resources of the cluster. Returns the list of what is left."""
    name = f"ray-vast-{cluster}"
    if head_ids:
        ec2.get_waiter("instance_terminated").wait(InstanceIds=head_ids)

    for group in _our_groups(ec2, cluster):
        for attempt in range(60):  # the network interface of the head can outlive the instance for a while
            try:
                ec2.delete_security_group(GroupId=group["GroupId"])
                break
            except botocore.exceptions.ClientError as e:
                if e.response["Error"]["Code"] != "DependencyViolation" or attempt == 59:
                    raise
                sleep(5)
        out(f"deleted security group {group['GroupId']}")

    for pair in _our_key_pairs(ec2, cluster):
        ec2.delete_key_pair(KeyName=pair["KeyName"])  # names are unique in a region
        out(f"deleted key pair {pair['KeyName']}")

    try:
        for role in iam.get_instance_profile(InstanceProfileName=name)["InstanceProfile"]["Roles"]:
            iam.remove_role_from_instance_profile(InstanceProfileName=name, RoleName=role["RoleName"])
        iam.delete_instance_profile(InstanceProfileName=name)
        out(f"deleted instance profile {name}")
    except iam.exceptions.NoSuchEntityException:
        pass
    try:
        for policy in iam.list_role_policies(RoleName=name)["PolicyNames"]:
            iam.delete_role_policy(RoleName=name, PolicyName=policy)
        iam.delete_role(RoleName=name)
        out(f"deleted role {name}")
    except iam.exceptions.NoSuchEntityException:
        pass

    left = [f"EC2 instance {i['InstanceId']}" for i in _head_instances(ec2, cluster)]
    left += [f"security group {g['GroupId']}" for g in _our_groups(ec2, cluster)]
    left += [f"key pair {p['KeyName']}" for p in _our_key_pairs(ec2, cluster)]
    for kind, get, kwargs in (("instance profile", iam.get_instance_profile, {"InstanceProfileName": name}),
                              ("role", iam.get_role, {"RoleName": name})):
        try:
            get(**kwargs)
            left.append(f"{kind} {name}")
        except iam.exceptions.NoSuchEntityException:
            pass
    return left


def down(cluster, region, session, vast, state_dir, sleep=time.sleep, out=print):
    """Remove everything of the cluster. Returns the list of what is left or not checked (empty on success).
    `vast` is None without a vast key. A vast error does not stop the AWS cleanup. An AWS error after the head was told to
    terminate does not stop the vast cleanup: `down` prints the result, then raises the error.

    The order: tell the head to terminate, because it rents instances; sweep vast at once, because each instance costs
    money; clean AWS, which waits for the head; sweep vast again, because the head can rent while it shuts down."""
    ec2, iam = _clients(session, region)

    def list_vast():
        """The vast instances of the cluster. Raises only VastError."""
        try:
            instances = vast.list_instances()
            if not isinstance(instances, list):
                raise TypeError
            return [{"id": i["id"], "label": i["label"]} for i in instances if i.get("label") == label(cluster)]
        except (ValueError, KeyError, TypeError, AttributeError) as e:  # the answer is not the expected JSON, or the key is not valid in a header
            raise VastError(f"unexpected {type(e).__name__}") from None

    def sweep_vast(rounds):
        """Destroy the vast instances and list again until vast lists none (a destroy can show late), at most `rounds`
        times. Returns the number of unused rounds."""
        if vast is None:
            return rounds
        for used in range(rounds):
            try:
                found = sweep(vast, list_vast(), cluster)
            except VastError:
                found = []  # stop; the check at the end of `down` reports the problem
            if not found:
                return rounds - used
            out(f"asked vast to destroy {len(found)} instance(s)")  # vast can refuse; the log has the reason
            sleep(5)
        return 0

    try:
        head_ids = [i["InstanceId"] for i in _head_instances(ec2, cluster)]
        if head_ids:
            ec2.terminate_instances(InstanceIds=head_ids)
    except (botocore.exceptions.ClientError, botocore.exceptions.BotoCoreError):
        out("the head could not be terminated, so nothing was cleaned up: the head and vast instances can still run and cost money")
        raise
    if head_ids:
        out(f"terminating head {', '.join(head_ids)}")

    if vast is None:
        out(f"warning: no vast key, so vast instances were not swept. Put VAST_API_KEY in .env and run `ray-vast down` again, or list "
            f"them with `vastai show instances` and destroy those with label {label(cluster)} (`vastai destroy instance ID`).")
    unused_rounds = sweep_vast(60)

    aws_error = None
    try:
        aws_left = _remove_aws(ec2, iam, cluster, head_ids, sleep, out)
    except (botocore.exceptions.ClientError, botocore.exceptions.BotoCoreError) as e:
        aws_left, aws_error = ["AWS resources (not checked)"], e
    else:
        for path in (Path(state_dir) / f"{cluster}.json", Path(state_dir) / f"{cluster}.known_hosts"):
            path.unlink(missing_ok=True)
        shutil.rmtree(Path(state_dir) / cluster, ignore_errors=True)

    sweep_vast(max(unused_rounds, 1))  # both sweeps share the 60 rounds, so an instance that vast keeps listing costs the wait only once
    vast_left, vast_problem = ["vast instances (not checked)"], ""
    if vast:
        try:
            vast_left = [f"vast instance {i['id']}" for i in list_vast()]
            if vast_left:
                vast_problem = f"vast still lists {len(vast_left)} instance(s)"
        except VastError as e:
            vast_problem = f"HTTP {e.status}" if e.status else str(e)  # not the body of the answer: it can be long, and vast wrote it

    left = vast_left + aws_left
    out("left: " + (", ".join(left) if left else "nothing"))
    if vast_problem:
        out(f"vast cleanup failed ({vast_problem}), so vast instances can still run and cost money. "
            f"Check the vast key, then run `ray-vast down` again.")
    if aws_error:
        out("AWS cleanup failed, so AWS resources may be left. Read the AWS error, then run `ray-vast down` again.")
        raise aws_error
    return left


def dashboard(ssh, ip, state_dir, cluster, port=8265, metrics=False, out=print):
    """Copy the cluster token to `<state_dir>/<cluster>/token`, print the env line for the Ray CLI, open the tunnel.
    `metrics`: forward the port of Grafana too, because the browser loads the charts from there. When the port is in use on
    the laptop, ssh prints a warning and opens the rest of the tunnel. A `port` in use is an error: the program there would
    get the token."""
    try:
        socket.create_server(("127.0.0.1", port)).close()
    except (OSError, OverflowError) as e:
        raise CliError(f"cannot use port {port} on this machine ({getattr(e, 'strerror', None) or e}). Choose another port with `--port`") from None
    token = ssh.run(ip, f"cat /home/{SSH_USER}/ray-vast-{cluster}/secrets/token").strip()
    token_file = Path(state_dir) / cluster / "token"
    token_file.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    token_file.parent.chmod(0o700)
    token_file.unlink(missing_ok=True)  # O_EXCL makes the mode apply to a fresh file
    with os.fdopen(os.open(token_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as f:
        f.write(token)
    out("for `ray job submit` set:")
    out(f"  export RAY_AUTH_MODE=token RAY_AUTH_TOKEN_PATH={shlex.quote(str(token_file))}")
    out(f"dashboard at http://127.0.0.1:{port} (Ctrl-C to close the tunnel); use --address http://127.0.0.1:{port}")
    out(f"the browser asks for a token; get it with: cat {shlex.quote(str(token_file))}")
    try:
        return ssh.interactive(ip, *NO_FORWARDING, "-N", "-L", f"{port}:127.0.0.1:8265", *(["-L", "3000:127.0.0.1:3000"] if metrics else []))
    except KeyboardInterrupt:  # Ctrl-C is the normal way to close the tunnel; subprocess.call has already killed ssh
        out("tunnel closed")
        return 0


def _public_ip():
    with urllib.request.urlopen("https://checkip.amazonaws.com", timeout=10) as response:
        return response.read().decode().strip()


def run(args):
    """Run the command in `args` (from cli.py) and return the exit code."""
    try:
        # A missing file and bad YAML are user errors: one line, no traceback.
        try:
            with open(args.cluster_yaml) as f:
                raw = yaml.safe_load(f)
        except OSError as e:
            raise CliError(f"cannot read {args.cluster_yaml}: {e.strerror or e}") from None
        except yaml.YAMLError as e:
            raise CliError(f"bad YAML in {args.cluster_yaml}: {' '.join(str(e).split())}") from None
        if not isinstance(raw, dict):
            raise CliError(f"{args.cluster_yaml}: the YAML must be a mapping (cluster_name:, provider:, ...)")
        cluster = raw.get("cluster_name")
        if not cluster:
            raise CliError("the YAML needs cluster_name")
        if not NAME_RE.fullmatch(cluster):
            raise CliError(f"cluster_name {cluster!r} must match {NAME_RE.pattern}")
        state_dir = Path.home() / ".ray-vast"
        state_dir.mkdir(exist_ok=True)
        # The other commands take the region that `up` saved in the state file. Without a state file, the region comes from the YAML.
        state_file = state_dir / f"{cluster}.json"
        saved = json.loads(state_file.read_text()) if args.command != "up" and state_file.exists() else {}
        head_type = (raw.get("available_node_types") or {}).get(raw.get("head_node_type")) or {}
        region = saved.get("region") or (head_type.get("node_config") or {}).get("region")
        if not region:
            raise CliError("the YAML needs node_config.region of the head node type")
        session = boto3.Session(region_name=region)  # the credentials: the AWS keys (`.env`), AWS_PROFILE, or the default
        ssh = Ssh(_key_file(state_dir, cluster), state_dir / f"{cluster}.known_hosts")

        if args.command == "up":
            # Where the head image gets ray-vast: --wheel, else the source tree (development), else PyPI.
            wheel = Path(args.wheel).expanduser() if args.wheel else None
            with tempfile.TemporaryDirectory() as tmp:
                if wheel is None and (SOURCE_TREE / "pyproject.toml").exists():
                    print(f"the head image will install ray-vast from a wheel built from the source tree {SOURCE_TREE}")
                    subprocess.run([sys.executable, "-m", "build", "--wheel", "--outdir", tmp, str(SOURCE_TREE)],
                                   check=True, capture_output=True, timeout=BUILD_TIMEOUT)
                    wheel = next(Path(tmp).glob("ray_vast-*.whl"))
                elif wheel:
                    print(f"the head image will install ray-vast from the wheel {wheel}")
                else:
                    print(f"the head image will install ray-vast=={__version__} from PyPI")
                up(args.cluster_yaml, raw, session, ssh, wheel=wheel, vast_key=_read_vast_key(),
                   operator_ip=_public_ip(), state_dir=state_dir)
        elif args.command == "down":
            try:
                vast = VastClient(_read_vast_key())
            except CliError:
                vast = None  # `down` cleans AWS, warns that the vast instances were not swept, and reports them as not checked
            left = down(cluster, region, session, vast, state_dir)
            return 1 if left else 0
        else:
            ec2, _ = _clients(session, region)
            heads = [i for i in _head_instances(ec2, cluster) if i["State"]["Name"] == "running"]
            if not heads:
                raise CliError(f"no running head for cluster {cluster}")
            ip = heads[0]["PublicIpAddress"]
            if not _key_file(state_dir, cluster).exists():
                raise CliError(f"no SSH key for cluster {cluster} at {_key_file(state_dir, cluster)}: `ray-vast up` makes it "
                               f"on the machine where it runs. Run attach and dashboard there.")
            if args.command == "attach":
                return ssh.interactive(ip, "-t")
            return dashboard(ssh, ip, state_dir, cluster, args.port, metrics=(raw.get("provider") or {}).get("metrics") is True)
    except botocore.exceptions.ProfileNotFound as e:  # user errors: one line, no traceback
        print(f"ray-vast {args.command}: the AWS profile {e.kwargs.get('profile')!r} (AWS_PROFILE) does not exist", file=sys.stderr)
        return 1
    except botocore.exceptions.NoCredentialsError:
        print(f"ray-vast {args.command}: no AWS credentials. Put AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY in .env",
              file=sys.stderr)
        return 1
    except (botocore.exceptions.ClientError, botocore.exceptions.BotoCoreError) as e:
        if isinstance(e, botocore.exceptions.BotoCoreError):  # no answer from AWS, or a wait that ended too late
            code, message = "", f"ray-vast {args.command}: AWS error: {e}"
        else:
            code = e.response["Error"]["Code"]
            message = f"ray-vast {args.command}: AWS error {code}: {e.response['Error'].get('Message', '')}"
        if "Denied" in code or code == "UnauthorizedOperation":
            message += "\nThe AWS user lacks a permission that ray-vast needs (IAM role, security group, EC2)."
        if args.command == "up":
            message += f"\nRun `ray-vast down {args.cluster_yaml}` to remove what was created."
        print(message, file=sys.stderr)
        return 1
    except subprocess.TimeoutExpired as e:
        print(f"ray-vast {args.command}: timed out after {e.timeout} s: {shlex.join(map(str, e.cmd))}", file=sys.stderr)
        return 1
    except (CliError, subprocess.CalledProcessError) as e:
        print(f"ray-vast {args.command}: {e}", file=sys.stderr)
        return 1
    return 0
