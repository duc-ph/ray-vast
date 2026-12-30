"""Worker bootloader and bootstrap in real containers on this box (Docker), against the fake head and fake vast.

Fake parts: the head, vast, and (except in the full-stack test) the `ray` CLI, which is tests/fakes/fake_ray_pkg
mounted on PYTHONPATH so `import ray` works and `ray start` is a stand-in. Container names start with `CONTAINER_PREFIX` (unique for each run).
"""
import json
import shutil
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from fakes.worker_world import BOOTLOADER_PATH, CONTAINER_PREFIX, FAKE_RAY_DIR, World

pytestmark = [pytest.mark.slow, pytest.mark.skipif(shutil.which("docker") is None, reason="needs Docker")]

RAY_IMAGE = "rayproject/ray:2.59.0-py311-cpu"
BOOTLOADER = BOOTLOADER_PATH.read_text()
FAST = {"RAYVAST_TIME_SCALE": "30"}
W = CONTAINER_PREFIX + "w"  # the name of the worker container in most tests


def docker(*args, check=True):
    result = subprocess.run(["docker", *args], capture_output=True, text=True, check=False)
    if check and result.returncode != 0:
        raise AssertionError(f"docker {args[0]} failed: {result.stdout}{result.stderr}")
    return result


def wait_for(condition, timeout=60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.2)
    return False


@pytest.fixture(scope="module")
def box_public_ip():
    try:
        return urllib.request.urlopen("https://api.ipify.org", timeout=5).read().decode().strip()
    except OSError:
        pytest.skip("no public IP echo reachable")


@pytest.fixture(scope="module")
def gateway():
    return docker("network", "inspect", "bridge", "-f", "{{(index .IPAM.Config 0).Gateway}}").stdout.strip()


@pytest.fixture(autouse=True)
def clean_containers():
    yield
    names = docker("ps", "-aq", "--filter", f"name=^{CONTAINER_PREFIX}", check=False).stdout.split()
    if names:
        docker("rm", "-f", *names, check=False)


@pytest.fixture
def bridge_world(tmp_path, gateway, box_public_ip):
    """Fakes on the docker gateway address; the container has its own netns and sees the box's public IP as egress."""
    world = World(tmp_path, head_ip=gateway, public_ip=box_public_ip)
    world.start()
    yield world
    world.stop()


def start_worker(name, world, tmp_path, *, image=RAY_IMAGE, script=BOOTLOADER, network="bridge",
                 cap_args=("--cap-drop", "NET_RAW"), fake_ray=True, env=None):
    """`docker run` the bootloader as the container command, as the provider's `args` do. Return the name."""
    env_file = tmp_path / f"{name}.env"
    values = world.env(**FAST)
    values.update(env or {})
    if fake_ray:
        values.update(PYTHONPATH="/fakeray", FAKE_RAY_OUT="/tmp/fakeray.json")
    env_file.write_text("".join(f"{k}={v}\n" for k, v in values.items()))
    args = ["run", "-d", "--name", name, "--env-file", str(env_file), "--network", network]
    args += cap_args
    if fake_ray:
        args += ["-v", f"{FAKE_RAY_DIR}:/fakeray:ro"]
    docker(*args, image, "sh", "-c", script)
    return name


def logs(name):
    result = docker("logs", name)
    return result.stdout + result.stderr


def test_net_raw_cap_and_host_network_fail_the_matching_host_checks(bridge_world, tmp_path):
    """The cap check reads the bounding set, so it works for the non-root user `ray` (its CapEff is always empty)."""
    world = bridge_world
    start_worker(f"{CONTAINER_PREFIX}w1", world, tmp_path, cap_args=("--cap-add", "NET_RAW"))
    assert wait_for(lambda: world.head.bodies("A", "/enroll"))
    checks = world.head.bodies("A", "/enroll")[0]["checks"]
    assert (checks["no_net_raw_admin"], checks["own_netns"]) == (False, True)
    docker("rm", "-f", f"{CONTAINER_PREFIX}w1")
    world.head.events.clear()
    start_worker(f"{CONTAINER_PREFIX}w2", world, tmp_path, network="host")
    assert wait_for(lambda: world.head.bodies("A", "/enroll"))
    checks = world.head.bodies("A", "/enroll")[0]["checks"]
    assert (checks["no_net_raw_admin"], checks["own_netns"]) == (True, False)


def test_image_without_ray_python_prints_a_clear_error_and_waits(bridge_world, tmp_path):
    start_worker(W, bridge_world, tmp_path, image="alpine:3.19", fake_ray=False)
    assert wait_for(lambda: "no Python with ray" in logs(W), timeout=30)
    time.sleep(1)  # an exit would make vast start the container again in a loop
    assert docker("inspect", "-f", "{{.State.Running}}", W).stdout.strip() == "true"
    assert bridge_world.head.events == []


def test_image_with_an_entrypoint_fails_clearly(bridge_world, tmp_path):
    """vast `args` become the arguments of the ENTRYPOINT, so `sh -c <script>` is not run as a command."""
    dockerfile = tmp_path / "Dockerfile"
    dockerfile.write_text(f'FROM {RAY_IMAGE}\nENTRYPOINT ["python"]\n')
    docker("build", "-q", "-t", f"{CONTAINER_PREFIX}entrypoint-image", "-f", str(dockerfile), str(tmp_path))
    try:
        start_worker(W, bridge_world, tmp_path, image=f"{CONTAINER_PREFIX}entrypoint-image")
        assert wait_for(lambda: docker("inspect", "-f", "{{.State.Running}}", W).stdout.strip() == "false")
        output = logs(W)
        print("ENTRYPOINT image output:", output.strip())
        assert docker("inspect", "-f", "{{.State.ExitCode}}", W).stdout.strip() != "0"
        assert "can't open file" in output and "/sh'" in output
        assert bridge_world.head.events == []
    finally:
        docker("rmi", "-f", f"{CONTAINER_PREFIX}entrypoint-image", check=False)


# Like /opt/nvidia/nvidia_entrypoint.sh of rayproject/ray:*-gpu: text on stdout and stderr, then `exec "$@"`.
NVIDIA_LIKE_ENTRYPOINT = """#!/bin/bash
echo "=========="
echo "== CUDA =="
echo "=========="
echo "WARNING: The NVIDIA Driver was not detected." >&2
echo
exec "$@"
"""


@pytest.fixture
def nvidia_like_image(tmp_path):
    """The Ray image with an ENTRYPOINT like NVIDIA's. Removed at the end."""
    context = tmp_path / "nvidia-like"
    context.mkdir()
    (context / "entrypoint.sh").write_text(NVIDIA_LIKE_ENTRYPOINT)
    (context / "entrypoint.sh").chmod(0o755)
    (context / "Dockerfile").write_text(f'FROM {RAY_IMAGE}\nCOPY entrypoint.sh /entrypoint.sh\nENTRYPOINT ["/entrypoint.sh"]\n')
    name = f"{CONTAINER_PREFIX}nvidia-like-image"
    docker("build", "-q", "-t", name, str(context))
    yield name
    docker("rmi", "-f", name, check=False)


@pytest.mark.parametrize("image", ["nvidia-like", "python:3.9-slim"])
def test_the_bootloader_execs_the_bootstrap_as_pid_1_which_enrolls_and_heartbeats(bridge_world, tmp_path, image, nvidia_like_image):
    """On the Ray image (Python 3.11, user ray) with an ENTRYPOINT that runs `exec "$@"`, and on a plain Python 3.9 (root).
    All four host checks are real."""
    world, entrypoint = bridge_world, image == "nvidia-like"
    start_worker(W, world, tmp_path, image=nvidia_like_image if entrypoint else image)
    assert wait_for(lambda: len(world.head.bodies("B", "/heartbeat")) >= 2), logs(W)
    assert ("== CUDA ==" in logs(W)) == entrypoint  # the ENTRYPOINT ran
    checks = world.head.bodies("A", "/enroll")[0]["checks"]
    expected = {"egress_ip_ok": True, "no_net_raw_admin": True, "own_netns": True, "shm_empty": True}
    assert {k: checks[k] for k in expected} == expected and "SKIPPED" not in checks["details"], checks["details"]
    assert wait_for(lambda: world.head.bodies("B", "/report")), logs(W)
    assert world.head.bodies("B", "/report")[0]["kind"] == "token_check" and world.head.bodies("B", "/report")[0]["ok"]
    assert docker("exec", W, "cat", "/proc/1/cmdline").stdout.split("\0")[1:2] == ["/tmp/rayvast-bootstrap.py"]


def test_the_image_info_line_of_up_survives_an_entrypoint_banner(nvidia_like_image):
    """`up` runs IMAGE_INFO in the derived image with its ENTRYPOINT; here ray_vast comes from the source tree."""
    from ray_vast.commands import IMAGE_INFO

    src = Path(__file__).resolve().parents[1] / "src"
    stdout = docker("run", "--rm", "-v", f"{src}:/rvsrc:ro", "-e", "PYTHONPATH=/rvsrc", nvidia_like_image,
                    "python", "-c", IMAGE_INFO).stdout
    assert "== CUDA ==" in stdout
    [line] = [x for x in stdout.splitlines() if x.startswith("RAYVAST_IMAGE_INFO ")]
    assert line == "RAYVAST_IMAGE_INFO 2.59.0 /rvsrc/ray_vast/shim/librayvast_shim.so"


def test_a_signal_to_pid_1_from_the_ray_user_reports_then_destroys_and_the_container_stays_up_without_a_secret(bridge_world, tmp_path):
    world = bridge_world
    start_worker(W, world, tmp_path)
    assert wait_for(lambda: world.head.bodies("B", "/report")), logs(W)
    assert docker("exec", W, "id", "-u").stdout.strip() == "1000"
    docker("exec", W, "kill", "-TERM", "1")
    assert wait_for(lambda: world.vast.destroys), logs(W)
    [(report_time, reason)] = [(e[0], e[3]["reason"]) for e in world.head.events if e[3] and e[3].get("kind") == "destroy"]
    assert "SIGTERM" in reason and report_time < world.vast.destroys[0][0]
    assert world.vast.bad_auth == 0 and world.vast.destroys[0][1] == world.instance_id
    time.sleep(2)
    assert docker("inspect", "-f", "{{.State.Running}}", W).stdout.strip() == "true"

    output = logs(W)
    node_key = docker("exec", W, "cat", "/tmp/rayvast/node.key").stdout
    for secret in (world.api_key, world.join_token, world.token, node_key.splitlines()[1]):
        assert secret not in output
    ray = json.loads(docker("exec", W, "cat", "/tmp/fakeray.json").stdout)
    assert "CONTAINER_API_KEY" not in ray["env"] and world.api_key not in ray["env"].values()
    assert "RAYVAST_JOIN_TOKEN" not in ray["env"] and world.join_token not in ray["env"].values()
    sent = json.dumps([e[3] for e in world.head.events])  # everything the worker sent to the head
    assert world.api_key not in sent and "container_api_key" not in sent


def test_no_zombies_after_50_short_orphan_children(bridge_world, tmp_path):
    spawn = "i=0; while [ $i -lt 50 ]; do (sleep 0.2 &); i=$((i+1)); done"
    count_zombies = "cat /proc/[0-9]*/status 2>/dev/null | grep -c '^State:.*zombie'"
    world = bridge_world
    start_worker(W, world, tmp_path)
    assert wait_for(lambda: world.head.bodies("B", "/heartbeat")), logs(W)
    docker("exec", W, "sh", "-c", spawn)
    time.sleep(4)
    assert docker("exec", W, "sh", "-c", count_zombies, check=False).stdout.strip() == "0"
    # Control: with a PID 1 that does not reap, the same commands leave zombies, so the count above means something.
    docker("run", "-d", "--name", f"{CONTAINER_PREFIX}control", RAY_IMAGE, "sleep", "3600")
    docker("exec", f"{CONTAINER_PREFIX}control", "sh", "-c", spawn)
    time.sleep(2)
    assert int(docker("exec", f"{CONTAINER_PREFIX}control", "sh", "-c", count_zombies, check=False).stdout.strip()) >= 40
