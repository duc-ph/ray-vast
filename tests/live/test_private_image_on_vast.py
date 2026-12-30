"""A cluster with a private image: `provider.image_login_env` names the variable with the registry login. The head logs in to
the registry for its image build, and vast pulls the image for one worker. The test is skipped unless you set both:
- RAYVAST_LIVE_PRIVATE_IMAGE: a private image with Ray 2.59, for example a copy of `rayproject/ray:2.59.0-py311-cpu`;
- RAYVAST_LIVE_IMAGE_LOGIN: its login, `-u <user> -p <token> <registry>`, with a read-only token. The token must stay valid
  for the whole test.
The login and its token join the secret scan of the records. The test compares them in memory only.
About 25 min; vast under $0.20 (one worker, 2 candidates), EC2 about $0.05."""
import hashlib
import json
import os
import secrets

import pytest

from cluster import JOBS
from livejob import workdir
from ray_vast.vast_api import parse_image_login


def test_a_private_image_runs_on_a_worker_and_the_login_stays_secret(record, run, new_cluster, tmp_path):
    image, login = os.environ.get("RAYVAST_LIVE_PRIVATE_IMAGE"), os.environ.get("RAYVAST_LIVE_IMAGE_LOGIN")
    if not image or not login:
        pytest.skip("set RAYVAST_LIVE_PRIVATE_IMAGE and RAYVAST_LIVE_IMAGE_LOGIN")
    _, token, _ = parse_image_login(login)
    run.secret(login)
    run.secret(token)
    cluster = new_cluster({
        "cluster_name": f"rvtest-priv-{secrets.token_hex(2)}",
        "provider": {"image": image, "image_login_env": "RAYVAST_LIVE_IMAGE_LOGIN", "max_dollars_per_hour": 1.0},
        "head_node_type": "head",
        "available_node_types": {
            "head": {"resources": {"CPU": 0}, "node_config": {"region": "us-west-2"}},
            "w": {"resources": {"CPU": 4, "GPU": 1}, "min_workers": 0, "max_workers": 1,
                  "node_config": {"disk_gb": 30, "offer_query": {"verified": {"eq": True}, "datacenter": {"eq": True},
                                                                 "inet_down": {"gte": 500}}}}},
    }, record.dir, tmp_path / "home")
    cluster.poller.start()
    try:
        cluster.up()
        up = cluster.up_output["stdout"] + cluster.up_output["stderr"]
        record.check("the output of up does not show the login", token not in up)
        record.check("the state file does not hold the login", token not in (cluster.state_dir / f"{cluster.name}.json").read_text())

        folder = f"/home/ubuntu/ray-vast-{cluster.name}/secrets"
        mode = cluster.ssh(f"stat -c %a {folder}/image_login").strip()
        record.check("the login file on the head has mode 600", mode == "600", mode)
        kept = cluster.ssh(f"sudo sh -c 'ls -d {folder}/docker /root/.docker/config.json 2>/dev/null; true'").split()
        record.check("docker on the head keeps no login after the build", not kept, kept)

        with cluster.tunnel() as env:
            job = cluster.job(env, ["python", "find_in_environ.py", str(len(token.encode())), hashlib.sha256(token.encode()).hexdigest()],
                              record.dir, name="find_in_environ", prefix="JOB_RESULT", timeout=2700,
                              working_dir=workdir(JOBS / "find_in_environ.py", JOBS / "jobcommon.py"))
        seen = {str(i["id"]) for row in cluster.timeline for i in row.get("instances", [])}
        record.check("a task ran on a rented worker", job.data.get("container_id") in seen, job.data.get("container_id"))
        record.check("no process of the worker has the login in its environment", job.word == "PASS", job.data)

        # Not a check: what vast itself shows of the login to each key of the account.
        record.data("vast_lists_the_login_with_the_instance", token in json.dumps(cluster.instances()))

        # `docker exec` starts as the image's user, the user of Ray, so it can read the environment of each Ray process.
        head_env = cluster.head_exec("env; cat /proc/[0-9]*/environ 2>/dev/null | tr '\\0' '\\n'; true")
        inspected = cluster.ssh("sudo docker inspect ray-vast-head")
        record.check("the environment of the Ray processes on the head was read", "RAY_AUTH_TOKEN_PATH=" in head_env)
        record.check("no environment or setting of the head container holds the login", token not in head_env + inspected)
        monitor = "\n".join(cluster.monitor_log())
        logs = cluster.ssh("sudo docker logs ray-vast-head 2>&1") + cluster.head_exec("cat /tmp/ray/session_latest/logs/* 2>/dev/null; true")
        record.check("the head log has the rental", "rented" in monitor)
        record.check("no log of the head holds the login", token not in monitor + logs)
        record.evidence("monitor.log", monitor)

        done = cluster.down()
        record.check("down: left nothing, exit 0", done.returncode == 0 and "left: nothing" in done.stdout, done.stdout[-300:])
    finally:
        cluster.poller.stop()
