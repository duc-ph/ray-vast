# Ray Train

PyTorch training works on one worker, with one or more GPUs (NCCL).

- **Train on one worker.** PyTorch DDP over 2 or more workers fails. Read [No multi-node Ray Train](../reference/limits.md#no-multi-node-ray-train). For more GPUs, use a node type with `GPU: 2` or more, for example [`gpu-80gb.yaml`](https://github.com/duc-ph/ray-vast/blob/main/src/ray_vast/examples/gpu-80gb.yaml).
- **Set `storage_path` to a cloud bucket.** The default fails with `A local path on the head node is not accessible by worker nodes`. The job needs [credentials](jobs.md#pass-credentials-to-the-job) that can write to the bucket. Anonymous S3 access (`s3://anonymous@...`) does not work.
- **Install PyTorch** [in the job](jobs.md#install-packages-with-runtime_env), or build it into the image.

## Settings

Always set the storage and the placement. You need the `CPU` value only if you set it below 1, or if `num_workers` is more than *N*.

`CPU` is the `CPU` of the node type in your cluster YAML. *N* is [the number of processes at once](many-tasks.md#the-number-of-processes-at-once) of the worker.
The values are an example for *N* = 10 and `CPU` = 24. Use the values of your workers.

```python
import torch
from ray.train import RunConfig, ScalingConfig
from ray.train.torch import TorchTrainer

def train_func(config):
    loader = torch.utils.data.DataLoader(dataset, batch_size=128, num_workers=2)  # small num_workers
    ...

trainer = TorchTrainer(
    train_func,
    scaling_config=ScalingConfig(
        num_workers=2,                  # at most N // 2 = 5; for GPUs, the GPUs of one worker
        use_gpu=True,
        resources_per_worker={"CPU": 2.4, "GPU": 1},   # CPU / N
        placement_strategy="STRICT_PACK",   # all Train worker processes on one worker
    ),
    run_config=RunConfig(storage_path="s3://my-bucket/experiments"),
)
trainer.fit()
```

| Setting | Value (*N* = 10, `CPU` = 24) | Formula |
|---|---|---|
| `resources_per_worker` (`CPU`) | 2.4 | `CPU` / *N* |
| `ScalingConfig(num_workers=...)` | 2 | *N* // 2 or fewer, and at most the GPUs of one worker |
| `placement_strategy` | `"STRICT_PACK"` | All Train worker processes on one worker |
| `DataLoader(num_workers=...)` | 2 | 2 or fewer. These processes count against the [process limit](many-tasks.md#threads). |

If a job hangs or an actor does not start, read [A job hangs or an actor does not start](../how-to/troubleshoot.md#a-job-hangs-or-an-actor-does-not-start).
If a job with 2 or more GPUs hangs at its start, read [A multi-GPU job hangs at the first NCCL call](../how-to/troubleshoot.md#a-multi-gpu-job-hangs-at-the-first-nccl-call).
