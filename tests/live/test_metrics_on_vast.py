"""A cluster with `provider.metrics: true` and one worker: Prometheus on the head scrapes the head and the worker, Grafana
serves the dashboards of Ray, and neither answers from outside. The memory of the head is data, not a check.
About 20 min; vast under $0.10 (one worker, 2 candidates), EC2 about $0.05."""
import json
import secrets
import shlex
import socket
import urllib.request
from pathlib import Path

from cluster import alive_workers
from liverun import wait_until

HEAD_PORTS = (6382, 44217, 44227)  # the metrics of the node, the autoscaler and the dashboard
DASHBOARDS = {f"{name} Dashboard" for name in ("Default", "Data", "Data LLM", "Serve", "Serve Deployment", "Serve LLM", "Serve LLM SGLang", "Train")}
GRAFANA = "http://127.0.0.1:3000"
TARGET_LIMIT_S = 90  # from a new node to its first scrape; far below 5 min, the default refresh of the target list


def test_prometheus_and_grafana_show_the_metrics_of_a_worker(record, new_cluster, tmp_path):
    cluster = new_cluster({
        "cluster_name": f"rvtest-met-{secrets.token_hex(2)}",
        "idle_timeout_minutes": 1,
        "provider": {"image": "rayproject/ray:2.59.0-py311-cpu", "max_dollars_per_hour": 1.0, "metrics": True},
        "head_node_type": "head",
        "available_node_types": {
            "head": {"resources": {"CPU": 0}, "node_config": {"region": "us-west-2"}},
            "w": {"resources": {"CPU": 4, "GPU": 1}, "min_workers": 0, "max_workers": 1,
                  "node_config": {"disk_gb": 30, "offer_query": {"verified": {"eq": True}, "datacenter": {"eq": True},
                                                                 "inet_down": {"gte": 500}}}}},
    }, record.dir, tmp_path / "home")

    def on_head(url, *options):
        return cluster.ssh(shlex.join(["curl", "-s", "-g", "-m", "20", *options, url]))

    def targets():
        """{instance label: health} of every target of Prometheus."""
        active = json.loads(on_head("http://127.0.0.1:9090/api/v1/targets"))["data"]["activeTargets"]
        return {t["labels"]["instance"]: t["health"] for t in active}

    def memory(when):
        text = cluster.ssh("free -m; sudo docker stats --no-stream --format '{{.Name}} {{.MemUsage}}'")
        record.evidence(f"memory_{when}.txt", text)
        record.data(f"memory_{when}", text.splitlines())

    cluster.poller.start()
    try:
        cluster.up()
        record.check("up says when the charts show", "charts:    in the dashboard, about a minute from now" in cluster.up_output["stdout"])
        head = {f"{cluster.head_ip}:{port}" for port in HEAD_PORTS}
        found = wait_until(targets, TARGET_LIMIT_S, done=lambda t: set(t) == head and set(t.values()) == {"up"})
        record.check("Prometheus sees every head target as up, and no other target", found.ok, found.seen or found.error)

        titles = wait_until(lambda: {d["title"] for d in json.loads(on_head(f"{GRAFANA}/api/search?type=dash-db"))}, 300,
                            done=lambda t: t == DASHBOARDS)
        record.check("Grafana has the 8 dashboards of Ray, without a login", titles.ok, titles.seen or titles.error)
        status = on_head(f"{GRAFANA}/api/user", "-u", "admin:admin", "-o", "/dev/null", "-w", "%{http_code}")
        record.check("Grafana refuses admin/admin", status == "401", status)
        status = on_head(f"{GRAFANA}/api/search", "-H", "Host: evil.example:3000", "-o", "/dev/null", "-w", "%{http_code}")
        record.check("Grafana does not answer under another host name", status == "301", status)

        with cluster.tunnel() as env:
            token = Path(env["RAY_AUTH_TOKEN_PATH"]).read_text()
            for path, message in (("prometheus_health", "prometheus running"), ("grafana_health", "Grafana running")):
                request = urllib.request.Request(f"{env['RAY_ADDRESS']}/api/{path}", headers={"Authorization": f"Bearer {token}"})
                with urllib.request.urlopen(request, timeout=30) as response:
                    answer = json.loads(response.read())
                record.check(f"the Ray dashboard says: {message}", answer["result"] and answer["msg"] == message, answer)

        listen = cluster.ssh("sudo ss -ltnH")
        record.evidence("ss_ltn.txt", listen)
        for port in (3000, 9090):
            # The security groups let worker IPs reach every TCP port of the head: the listen address must keep the port private.
            addresses = {line.split()[3] for line in listen.splitlines() if line.split()[3].endswith(f":{port}")}
            record.check(f"port {port} listens on 127.0.0.1 only", addresses == {f"127.0.0.1:{port}"}, sorted(addresses))
            try:
                socket.create_connection((cluster.head_ip, port), timeout=5).close()
                reach = "open"
            except OSError as e:
                reach = type(e).__name__
            record.check(f"port {port} of the head does not answer from outside", reach != "open", reach)
        memory("head_only")

        cluster.set_shape({"w": 1})
        joined = wait_until(lambda: alive_workers(cluster, "node_ip").get("w"), 1500)
        record.require("one worker joined", joined.ok, joined.seen or joined.error)
        [worker_ip] = joined.seen
        of_worker = lambda t: {instance: health for instance, health in t.items() if instance.startswith(f"{worker_ip}:")}
        found = wait_until(targets, TARGET_LIMIT_S, done=lambda t: set(of_worker(t).values()) == {"up"})
        record.check("Prometheus sees the worker target as up", found.ok, found.seen or found.error)

        [source] = json.loads(on_head(f"{GRAFANA}/api/datasources"))
        query = json.dumps({"from": "now-5m", "to": "now", "queries": [{
            "refId": "A", "datasource": {"uid": source["uid"]}, "expr": f'ray_node_mem_used{{ip="{worker_ip}"}}', "instant": True}]})

        def worker_memory():
            answer = json.loads(on_head(f"{GRAFANA}/api/ds/query", "-H", "Content-Type: application/json", "-d", query))
            return [values[-1] for frame in answer["results"]["A"]["frames"] for values in frame["data"]["values"][1:] if values]
        used = wait_until(worker_memory, 120)
        record.check("a query through Grafana gives the memory of the worker", used.ok and used.seen[0] > 0, used.seen or used.error)
        memory("one_worker")

        cluster.set_shape({})  # max_workers 0: the autoscaler ends the worker
        gone = wait_until(targets, 900, done=lambda t: set(t) == head)
        record.check("the target of the worker goes away after the worker ends", gone.ok, gone.seen or gone.error)

        done = cluster.down()
        record.check("down: left nothing, exit 0", done.returncode == 0 and "left: nothing" in done.stdout, done.stdout[-300:])
    finally:
        cluster.poller.stop()
