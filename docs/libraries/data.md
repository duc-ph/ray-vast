# Ray Data

Reads, maps, shuffles, `groupby` and GPU batch inference work on one worker and across workers.

Write the output to a cloud bucket, for example `write_parquet("s3://my-bucket/out")`. With a local path such as `/tmp/out`, the files stay on each worker.
The job needs [credentials](jobs.md#pass-credentials-to-the-job) for the bucket.

## Settings

Most jobs need no settings. If the cluster has more CPUs than processes, tasks wait for a free process, and a shuffle (`groupby`, `random_shuffle`, `sort`) can start slowly.
This is the case for a node type with `CPU` above *N*, [the number of processes at once](many-tasks.md#the-number-of-processes-at-once) of the worker. Then limit the CPUs that Ray Data uses.

The value is an example for one worker with *N* = 10. Use the *N* of your workers.

```python
import ray
from ray.data import DataContext, ExecutionResources

ctx = DataContext.get_current()
ctx.execution_options.resource_limits = ExecutionResources(cpu=10)   # N x workers

ds = ray.data.read_parquet("s3://my-bucket/in")
ds = ds.map_batches(my_fn)
ds.groupby("key").count().write_parquet("s3://my-bucket/out")
```

Do not set `num_cpus` below 1 on `map_batches`. The limit counts CPUs, so it would then allow too many processes.

If a job hangs or an actor does not start, read [A job hangs or an actor does not start](../how-to/troubleshoot.md#a-job-hangs-or-an-actor-does-not-start).
