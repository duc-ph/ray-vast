# Ray Data

Reads, maps, shuffles, `groupby` and GPU batch inference work on one worker and across workers.

Write the output to a cloud bucket, for example `write_parquet("s3://my-bucket/out")`. With a local path such as `/tmp/out`, the files stay on each worker.
The job needs [credentials](jobs.md#pass-credentials-to-the-job) for the bucket.

## When you need the settings

- You use a hash shuffle (`groupby`, `random_shuffle`) on a cluster with more CPUs than *N*. Ray Data starts one shuffle aggregator for each CPU of the cluster (up to 128). The job then hangs, or fails with `Failed to startup worker after retrying 5 times ... _shuffle_block`.
- You set `num_cpus` below 1 on `map_batches`.

Reads and maps with the defaults need no settings.

## Settings

*N* is [the number of processes at once](many-tasks.md#the-number-of-processes-at-once) of the worker.
The values are an example for *N* = 10. Use the *N* of your workers. For a shuffle, use all the settings together.

```python
import ray
from ray.data import DataContext, ExecutionResources, TaskPoolStrategy

ctx = DataContext.get_current()
ctx.max_hash_shuffle_aggregators = 2                                # N // 4
ctx.execution_options.resource_limits = ExecutionResources(cpu=2)   # N // 4

ds = ray.data.read_parquet("s3://my-bucket/in",
                           concurrency=2,             # N // 4
                           override_num_blocks=5)     # N // 2
ds = ds.map_batches(my_fn, compute=TaskPoolStrategy(size=2))   # N // 4
ds.groupby("key").count().write_parquet("s3://my-bucket/out")
```

| Setting | Value (*N* = 10) | Formula |
|---|---|---|
| `max_hash_shuffle_aggregators` | 2 | *N* // 4 |
| `execution_options.resource_limits` (`cpu`) | 2 | *N* // 4 |
| Read `concurrency` | 2 | *N* // 4 |
| `map_batches(compute=TaskPoolStrategy(size=...))` | 2 | *N* // 4 |
| `override_num_blocks` of the read | 5 | *N* // 2. It limits the `_shuffle_block` tasks. `resource_limits` does not limit them. |

- Do not set `num_cpus` on the tasks of Ray Data. These settings limit them.
- With few blocks, each block is large. Check the memory of your workers.
- These limits are for the full cluster. With more workers, the job uses only a part of the cluster.

If a job hangs or an actor does not start, read [A job hangs or an actor does not start](../how-to/troubleshoot.md#a-job-hangs-or-an-actor-does-not-start).
