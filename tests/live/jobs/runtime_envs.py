# The runtime envs that the dashboard on the head reads from the agents of the workers, while a task uses the runtime env of this job
# (env var RV_LISTED). The head has 0 CPUs, so the task runs on a worker. Ray lists an env only while something uses it.
# Not `ray list runtime-envs`: it fails on an env without a result, and Ray keeps such an env on a worker that starts after a job
# ended and its package expired. Result line: `RUNTIME_ENVS_JSON {"on_workers": <count>}`.
import json
import time

import ray
from ray.util.state import StateApiClient

ray.init()
task = ray.remote(num_cpus=1)(lambda: time.sleep(30)).remote()
time.sleep(15)
reply = StateApiClient(address="http://127.0.0.1:8265")._make_http_get_request("/api/v0/runtime_envs", {"limit": 1000, "timeout": 30}, 40, True)
head = ray.get_runtime_context().get_node_id()
print("RUNTIME_ENVS_JSON", json.dumps({"on_workers": sum("RV_LISTED" in str(e["runtime_env"]) and e["node_id"] != head
                                                         for e in reply["result"])}))
