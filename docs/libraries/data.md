# Ray Data

Reads, maps, shuffles, `groupby` and GPU batch inference work on one worker and across workers.

Write the output to a cloud bucket, for example `write_parquet("s3://my-bucket/out")`. With a local path such as `/tmp/out`, the files stay on each worker.
The job needs [credentials](jobs.md#pass-credentials-to-the-job) for the bucket.

## Settings

You need a setting only if a node type has `CPU` above 54. Then a worker has more CPUs than [processes at once](many-tasks.md#the-number-of-processes-at-once) (*N*).
The tasks wait for a free process, and a `groupby` can start slowly. Limit the CPUs that Ray Data uses to *N* for each worker.

```python
import ray
from ray.data import DataContext, ExecutionResources

ctx = DataContext.get_current()
ctx.execution_options.resource_limits = ExecutionResources(cpu=54)   # N x workers

ds = ray.data.read_parquet("s3://my-bucket/in")
ds = ds.map_batches(my_fn)
ds.groupby("key").count().write_parquet("s3://my-bucket/out")
```

The limit counts CPUs. So with `num_cpus` below 1 on `map_batches`, it allows more than *N* processes.

## Do not use the disk shuffle

Do not set `use_disk_based_hash_shuffle` or `RAY_DATA_ENABLE_DISK_SHUFFLE`. This shuffle sends the data between workers without encryption, on a port that vast does not open.

If a job hangs or an actor does not start, read [A job hangs or an actor does not start](../how-to/troubleshoot.md#a-job-hangs-or-an-actor-does-not-start).
