# Ray Serve

Replicas, GPU replicas, `DeploymentHandle` calls and HTTP work on one worker and across workers.

## Run it

Deploy the app with a job. The script calls `serve.run(app, route_prefix="/")`. The app stays up after the job ends, so its workers cost money until you run `ray-vast down`.

```bash
ray job submit --working-dir job -- python serve_app.py
```

The head does not open port 8000 to your laptop. To call the app over HTTP, open an SSH tunnel in another terminal. `ray-vast up` prints the head IP.

```bash
ssh -i ~/.ray-vast/<cluster_name>/ssh_key.pem -o UserKnownHostsFile=~/.ray-vast/<cluster_name>.known_hosts -N -L 18000:127.0.0.1:8000 ubuntu@<head ip>
curl http://127.0.0.1:18000/
```

`DeploymentHandle` calls from a job need no tunnel.

## Settings

You need these settings only if your replicas ask for less than 1 CPU, or if you want more than *N* replicas on one worker. With too many replicas, `serve.run` hangs.

`CPU` is the `CPU` of the node type in your cluster YAML. *N* is [the number of processes at once](many-tasks.md#the-number-of-processes-at-once) of the worker.
The values are an example for *N* = 10 and `CPU` = 8. Use the values of your workers.

```python
from ray import serve

@serve.deployment(
    num_replicas=10,                        # at most N for each worker
    ray_actor_options={"num_cpus": 0.8},    # CPU / N
)
class Model:
    def __call__(self, request):
        ...

serve.run(Model.bind(), route_prefix="/")
```

| Setting | Value (*N* = 10, `CPU` = 8) | Formula |
|---|---|---|
| `ray_actor_options={"num_cpus": ...}` | 0.8 | `CPU` / *N* |
| `num_replicas` (or `max_replicas` of `autoscaling_config`) | 10 for each worker | *N* × workers |

If a job hangs or an actor does not start, read [A job hangs or an actor does not start](../how-to/troubleshoot.md#a-job-hangs-or-an-actor-does-not-start).
