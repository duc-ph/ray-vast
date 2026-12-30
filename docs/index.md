# ray-vast

ray-vast runs a Ray cluster with the head on AWS EC2 and the workers on [vast.ai](https://vast.ai/).
You keep the normal Ray workflow. Only the cluster commands change: `ray-vast up`, `ray-vast dashboard` and `ray-vast down`.

## Why

vast.ai is a market with cheaper GPUs than the large cloud providers. But its instances do not fit a normal Ray cluster:

- An instance is a container on a host that many renters can share.
- Instances communicate over the public internet, across NAT. There is no private network.
- An instance can stop at any time, and its IP address can change.
- The number of ports, processes and threads has hard limits.

ray-vast gives Ray an autoscaler that rents vast instances and works within these limits.
TLS encrypts the Ray traffic between the nodes, and each Ray call needs a token.

The vast host has root access to the worker container. Read the [Security model](security.md) before you use private data.

## How it works

1. `ray-vast up` makes the EC2 head and starts Ray on it.
2. Your job asks for resources. The autoscaler rents vast instances.
3. Each instance checks its host, proves its identity to the head, and joins Ray as a worker.
4. Ray runs your tasks on the workers.
5. Ray removes an idle worker after `idle_timeout_minutes`. `ray-vast down` removes the head and all workers.

Read [Architecture](explanation/architecture.md) for more.

## Start here

- [Getting started](getting-started.md): your first cluster, step by step.
- [Submit jobs](libraries/jobs.md) and [Ray libraries](libraries/index.md): run your work.
- [Configuration](reference/configuration.md): the cluster YAML.
- [Find logs and troubleshoot](how-to/troubleshoot.md): when something fails.
