# Ray Tune

Trials, ASHA and GPU trials work on one worker and across workers.

Set `storage_path` to a cloud bucket. The default fails with `Unable to set up cluster storage ... A local path on the head node is not accessible by worker nodes`.
The job needs [credentials](jobs.md#pass-credentials-to-the-job) that can write to the bucket. Anonymous S3 access (`s3://anonymous@...`) does not work.

## Settings

Always set `storage_path`. You need the other values only if your trials ask for less than 1 CPU, or if each trial starts Ray tasks of its own. Then too many trials at once can hang.

`CPU` is the `CPU` of the node type in your cluster YAML. *N* is [the number of processes at once](many-tasks.md#the-number-of-processes-at-once) of the worker.
The values are an example for *N* = 10 and `CPU` = 24. Use the values of your workers.

```python
from ray import tune

tuner = tune.Tuner(
    tune.with_resources(trainable, {"cpu": 2.4}),                 # CPU / N
    param_space={"x": tune.uniform(0, 1)},
    tune_config=tune.TuneConfig(num_samples=60, metric="score", mode="max",
                                max_concurrent_trials=5),        # N // 2
    run_config=tune.RunConfig(storage_path="s3://my-bucket/experiments"),
)
tuner.fit()
```

| Setting | Value (*N* = 10, `CPU` = 24) | Formula |
|---|---|---|
| CPUs of each trial | 2.4 | `CPU` / *N* |
| `max_concurrent_trials`, for the full cluster | 5 | *N* // 2 |

### Trials that start Ray tasks

Ray starts a task of a trial only in the bundles of the trial. If no bundle is free, the task does not start, and Tune shows `No trial resources are available`.
Give each trial one bundle for itself, and one bundle for each task that it runs at the same time:

```python
import ray
from ray import tune

@ray.remote(num_cpus=2.4)                                        # CPU / N
def evaluate(x):
    return x

def trainable(config):
    tune.report({"score": ray.get(evaluate.remote(config["x"]))})

resources = tune.PlacementGroupFactory([{"CPU": 2.4}, {"CPU": 2.4}])   # the trial, and its task
tuner = tune.Tuner(tune.with_resources(trainable, resources), ...)
```

If a job hangs or an actor does not start, read [A job hangs or an actor does not start](../how-to/troubleshoot.md#a-job-hangs-or-an-actor-does-not-start).
