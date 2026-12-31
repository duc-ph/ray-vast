# Submit jobs

You send work to a ray-vast cluster with Ray Jobs. The driver of the job runs on the head, or on a worker if you use `--entrypoint-num-gpus` or `--entrypoint-num-cpus`. Its tasks and actors run on the workers.

## Run it

You need a cluster YAML. Read [Getting started](../getting-started.md#4-write-a-cluster-yaml).

Terminal 1: start the cluster and the tunnel. Keep the tunnel open.

```bash
ray-vast up cluster.yaml
ray-vast dashboard cluster.yaml
```

Terminal 2: run the `export` line that `dashboard` printed. Without it, `ray job submit` fails with an authentication error. Then submit the job.

```bash
export RAY_AUTH_MODE=token RAY_AUTH_TOKEN_PATH=~/.ray-vast/<cluster_name>/token
export RAY_ADDRESS=http://127.0.0.1:8265
ray job submit --working-dir job -- python my_job.py
ray job list
ray job logs <job id>
ray job stop <job id>
```

When you finish:

```bash
ray-vast down cluster.yaml
```

If a job does not start or hangs, read [Find logs and troubleshoot](../how-to/troubleshoot.md).

## Commands: Ray and ray-vast

| Plain Ray | ray-vast |
|---|---|
| `ray up`, `ray down`, `ray dashboard` | `ray-vast up`, `ray-vast down`, `ray-vast dashboard` |
| `ray attach` | `ray-vast attach` (a shell on the EC2 instance, not in the Ray container) |
| `ray exec`, `ray rsync-up`, `ray rsync-down` | Not available. Use `--working-dir` and `runtime_env`. |
| `ray job submit`, `list`, `logs`, `stop` | The same, through the dashboard tunnel. |
| `ray.init("ray://...")` from your laptop | Not available. Use `ray job submit` or `JobSubmissionClient`. |

## Send your code with `--working-dir`

Ray uploads the directory to the head, and each worker downloads it.
Keep the directory small, because Ray limits the upload size. Put large data in cloud storage.

!!! warning
    Ray sends every file of the directory, also `.env`. The vast host can read these files.
    Use a directory that holds only your code. Do not use the directory with your `.env`.

## Install packages with `runtime_env`

```bash
ray job submit --working-dir job \
  --runtime-env-json '{"pip": ["torch==2.7.1"]}' \
  -- python my_job.py
```

The head and each new worker install the packages again. For torch, this takes several minutes.
If every job needs a package, build it into the image. Read [Your own image](../how-to/node-types.md#your-own-image).
Do not install another `ray` version with `pip`.

## Pass credentials to the job

Put credentials in `runtime_env` `env_vars`:

```bash
ray job submit --working-dir job \
  --runtime-env-json '{"env_vars": {"AWS_ACCESS_KEY_ID": "...", "AWS_SECRET_ACCESS_KEY": "..."}}' \
  -- python my_job.py
```

!!! warning
    The credentials go to every worker that runs the job. The vast host can read them.
    Use credentials with the minimum permissions, for example an IAM user that can only read and write one S3 prefix.
    Read [Security model](../security.md).

## Ask for GPUs

Ask for GPUs in your tasks and actors (`@ray.remote(num_gpus=1)`).
The autoscaler then rents a worker of a node type that has a GPU.

## Write results to cloud storage

The disk of a worker is gone when the worker ends, and Ray removes idle workers. A local path such as `/tmp/out` is a different directory on each worker.
Write results, checkpoints and shared files to a cloud bucket.
