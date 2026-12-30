# Many tasks or actors

Each worker runs a limited number of Ray processes at the same time.
This page tells you when this limit matters, and what to do.

## The number of processes at once

Each task, actor, Serve replica, Tune trial, Train worker and RLlib env runner is one Ray process.
A worker runs at most *N* of them at the same time. *N* depends on the host, because vast limits the ports, processes and threads of a container:

| `cpu_cores_effective` of the host | Process and thread limit | *N* |
|---|---|---|
| 5 | 1024 | 6 |
| 6 | 1280 | 10 |
| 7 | 1536 | 14 |
| 8 | 1792 | 19 |
| 12 | 2816 | 36 |
| 16 | 3840 | 53 |
| 17 or more | 4096 or more | 54 |

A host with few open ports has a lower *N*: at most its `direct_port_count` minus 10.

Each worker prints its *N* as `processes at once` in its start line. Read it in the vast console, or with `vastai logs <instance id>`:

```text
bootstrap: limits: pids.max 1536 (cgroup v2), cpus 6, processes at once 14, worker ports 18, soft limit 6, grpc threads 4, startup concurrency 8
```

## When you need to do something

The provider rents only hosts where *N* is at least the `CPU` of the node type, for `CPU` up to 54.
So one task for each CPU always fits.

You need the settings only in these cases:

- You start many tasks or actors with `num_cpus` below 1.
- You start many actors with the default options. Such an actor needs 1 CPU to start, but it holds 0 CPUs while it runs. So Ray does not limit the number of these actors on a worker.
- A node type has `CPU` above 54.
- A library page names your case, for example a Ray Tune trial that starts its own tasks.

When there are too many processes, tasks wait. An actor can hang or fail, and a job that needs more than *N* processes at once can hang. Read [A job hangs or an actor does not start](../how-to/troubleshoot.md#a-job-hangs-or-an-actor-does-not-start).

## The general fix

Give each process a part of the CPUs of the worker: `num_cpus` = `CPU` / *N*. `CPU` is the `CPU` of the node type in your cluster YAML.
Then Ray puts at most *N* of them on one worker. For example, with `CPU: 8` and *N* = 10, use `num_cpus=0.8`.
Round down, not up: with `CPU: 4` and *N* = 14, use 0.285. With 0.286, only 13 processes fit, and a job that waits for all 14 hangs.

The library pages give the settings for each library: [Ray Core](core.md#settings), [Ray Data](data.md#settings), [Ray Train](train.md#settings), [Ray Tune](tune.md#settings), [Ray Serve](serve.md#settings), [RLlib](rllib.md#settings).

## Threads

The process limit also counts threads and child processes. Keep each Ray process under about 60 threads.
With the defaults of Ray, PyTorch and Arrow stay below this. Look for these causes in your code:

- A thread pool that takes its size from the visible CPUs. A container often sees all CPUs of the host, for example 384. Give your pools a fixed size, for example `ThreadPoolExecutor(max_workers=4)`.
- A call that raises the thread count, for example `torch.set_num_threads()`.
- Many child processes, for example a large `DataLoader` `num_workers`.
