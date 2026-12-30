# Ray Core

Tasks, actors, actor restarts, placement groups and objects work on one worker and across workers.
Large objects move over [the public internet](../reference/limits.md#traffic-goes-over-the-public-internet).

## When you need the settings

- You start many tasks or actors with `num_cpus` below 1, or many actors with the default options. Read [Many tasks or actors](many-tasks.md#when-you-need-to-do-something).
- Your actors each wait for a task of their own. If the actors take all processes, the tasks get none, and the job hangs.
- The node type has `CPU` above 54.

## Settings

`CPU` is the `CPU` of the node type in your cluster YAML. *N* is [the number of processes at once](many-tasks.md#the-number-of-processes-at-once) of the worker.
The values are an example for *N* = 10 and `CPU` = 8. Use the values of your workers.

```python
import ray

@ray.remote(num_cpus=0.8)          # CPU / N
def child(i):
    ...

@ray.remote(num_cpus=0.8)          # CPU / N
class Runner:
    def work(self, i):
        return ray.get(child.remote(i))   # the actor waits for a task: 2 processes

pool = [Runner.remote() for _ in range(5)]   # N // 2, because each call also needs a task
```

| Setting | Value (*N* = 10, `CPU` = 8) | Formula |
|---|---|---|
| `num_cpus` of each task and actor | 0.8 | `CPU` / *N* |
| Actors that wait for a task | 5 | *N* // 2 |

You can get `CPU` in your driver. This needs at least one worker, because the head has `CPU: 0`:

```python
CPUS = max(n["Resources"]["CPU"] for n in ray.nodes()
           if n["Alive"] and n["Resources"].get("CPU", 0) > 0)
```

If your worker node types have different `CPU` values, this gives the largest. Then the workers of the smaller node types run fewer tasks at the same time.

If a job hangs or an actor does not start, read [A job hangs or an actor does not start](../how-to/troubleshoot.md#a-job-hangs-or-an-actor-does-not-start).
