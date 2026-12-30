# RLlib

Env runners work on one worker and across workers. Learners work on one worker only.

- **Put all learners on one worker.** Learners on 2 or more workers hang at the start (`[c10d] The server socket ... has timed out`). Read [No multi-node Ray Train](../reference/limits.md#no-multi-node-ray-train). For 2 learners, use a node type with `GPU: 2`, for example [`gpu-80gb.yaml`](https://github.com/duc-ph/ray-vast/blob/main/src/ray_vast/examples/gpu-80gb.yaml).
- **Install PyTorch** [in the job](jobs.md#install-packages-with-runtime_env), or build it into the image.

## Settings

Always use `STRICT_PACK` for learners. You need the CPU values only if you set `num_cpus_per_env_runner` below 1, or if you want more than *N* env runners on one worker. With too many env runners, the build hangs, or RLlib trains with fewer env runners than you asked for.

`CPU` is the `CPU` of the node type in your cluster YAML. *N* is [the number of processes at once](many-tasks.md#the-number-of-processes-at-once) of the worker.
The values are an example for *N* = 10 and `CPU` = 24. Use the values of your workers.

Set the env runners:

```python
from ray.rllib.algorithms.ppo import PPOConfig

config = (PPOConfig().environment("CartPole-v1")
          .env_runners(num_env_runners=2,             # 2 (tested); N // 2 or fewer for each worker
                       num_envs_per_env_runner=20,     # more environments here, not more runners
                       num_cpus_per_env_runner=2.4))   # CPU / N
algo = config.build_algo()
algo.train()
```

Put all learners on one worker. Run the algorithm through Tune with `STRICT_PACK`:

```python
from ray import tune

config = (PPOConfig().environment("CartPole-v1")
          .env_runners(num_env_runners=0)
          .learners(num_learners=2, num_gpus_per_learner=1, num_cpus_per_learner=2.4)   # CPU / N
          .resources(placement_strategy="STRICT_PACK"))   # all learners on one worker
tune.Tuner(config.algo_class, param_space=config,
           run_config=tune.RunConfig(
               stop={"training_iteration": 2},
               checkpoint_config=tune.CheckpointConfig(checkpoint_at_end=False))).fit()
```

For checkpoints, add `storage_path="s3://my-bucket/experiments"` to `RunConfig`, as for [Ray Tune](tune.md).

| Setting | Value (*N* = 10, `CPU` = 24) | Formula |
|---|---|---|
| `num_cpus_per_env_runner`, `num_cpus_per_learner` | 2.4 | `CPU` / *N* |
| `num_env_runners` | 2 | *N* // 2 or fewer for each worker |
| `num_envs_per_env_runner` | 20 | The environments you need / `num_env_runners` |
| `num_learners` | 2 | At most the GPUs of one worker |

For more samples, use more environments in each env runner, not more env runners.
A vector environment that starts subprocesses (for example a `gymnasium` async vector environment) makes many child processes. They count against the [process limit](many-tasks.md#threads).

If a job hangs or an actor does not start, read [A job hangs or an actor does not start](../how-to/troubleshoot.md#a-job-hangs-or-an-actor-does-not-start).
If a job with 2 or more GPU learners fails with `peer access is not supported between these two devices`, read [the fix](../how-to/troubleshoot.md#a-multi-gpu-job-fails-with-peer-access-is-not-supported-between-these-two-devices).
