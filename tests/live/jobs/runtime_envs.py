# `ray list runtime-envs` on the head, while a task uses the runtime env of this job (env var RV_LISTED). The head has 0 CPUs, so the
# task runs on a worker. Ray lists an env only while something uses it. Result line: `RUNTIME_ENVS_JSON {"on_workers": <count>}`.
import json
import subprocess
import time

import ray

ray.init()
task = ray.remote(num_cpus=1)(lambda: time.sleep(30)).remote()
time.sleep(15)
out = subprocess.check_output(["ray", "list", "runtime-envs", "--address", "http://127.0.0.1:8265", "--format=json"], text=True)
envs = json.loads(out)
head = ray.get_runtime_context().get_node_id()
print("RUNTIME_ENVS_JSON", json.dumps({"on_workers": sum("RV_LISTED" in str(e["runtime_env"]) and e["node_id"] != head for e in envs)}))
