# ray-vast

Run a Ray cluster with the head on AWS EC2 and the workers on vast.ai.
You keep the normal Ray workflow. Only the cluster commands change: `ray-vast up`, `ray-vast dashboard` and `ray-vast down`.

**Documentation: https://duc-ph.github.io/ray-vast/**

## Why

vast.ai is a market with cheaper GPUs than the large cloud providers. But its instances do not fit a normal Ray cluster:

- An instance is a container on a host that many renters can share.
- Instances communicate over the public internet, across NAT. There is no private network.
- An instance can stop at any time, and its IP address can change.
- The number of ports, processes and threads has hard limits.

ray-vast gives Ray an autoscaler that rents vast instances and works within these limits.
TLS encrypts the Ray traffic between the nodes, and each Ray call needs a token.

The vast host has root access to the worker container. Read the [security model](https://duc-ph.github.io/ray-vast/security/) before you use private data.

## Ray libraries

| Library | One worker | Many workers | What to know |
|---|---|---|---|
| [Ray Core](https://duc-ph.github.io/ray-vast/libraries/core/) | ✅ | ✅ | |
| [Ray Data](https://duc-ph.github.io/ray-vast/libraries/data/) | 🟨 | 🟨 | Write the output to a cloud bucket. A local output path stays on each worker. |
| [Ray Train](https://duc-ph.github.io/ray-vast/libraries/train/) | 🟨 | ❌ | Write checkpoints to a cloud bucket. Training across workers fails behind the NAT of vast. Use one worker with many GPUs. |
| [Ray Tune](https://duc-ph.github.io/ray-vast/libraries/tune/) | 🟨 | 🟨 | Write checkpoints to a cloud bucket. |
| [Ray Serve](https://duc-ph.github.io/ray-vast/libraries/serve/) | ✅ | ✅ | |
| [RLlib](https://duc-ph.github.io/ray-vast/libraries/rllib/) | ✅ | 🟨 | Put all learners on one worker. Learners across workers fail behind the NAT of vast. |

✅ works. 🟨 works with an extra change. ❌ the main use fails.

## Install

```
pip install ray-vast "ray[default]==2.61.*"
```

Keep the Ray pin. Ray on your laptop must match Ray in the cluster image, and ray-vast is tested only with Ray 2.61.
Then follow [Getting started](https://duc-ph.github.io/ray-vast/getting-started/).

## Documentation

- [Getting started](https://duc-ph.github.io/ray-vast/getting-started/)
- Run your work: [submit jobs](https://duc-ph.github.io/ray-vast/libraries/jobs/), [Ray libraries](https://duc-ph.github.io/ray-vast/libraries/), [many tasks or actors](https://duc-ph.github.io/ray-vast/libraries/many-tasks/).
- How-to guides: [choose node types and GPU images](https://duc-ph.github.io/ray-vast/how-to/node-types/), [control cost](https://duc-ph.github.io/ray-vast/how-to/control-cost/), [troubleshoot](https://duc-ph.github.io/ray-vast/how-to/troubleshoot/), [clean up](https://duc-ph.github.io/ray-vast/how-to/clean-up/).
- Reference: [CLI](https://duc-ph.github.io/ray-vast/reference/cli/), [configuration](https://duc-ph.github.io/ray-vast/reference/configuration/), [limits](https://duc-ph.github.io/ray-vast/reference/limits/), [AWS permissions](https://duc-ph.github.io/ray-vast/reference/iam/), [changelog](https://duc-ph.github.io/ray-vast/reference/changelog/).
- How it works: [architecture](https://duc-ph.github.io/ray-vast/explanation/architecture/), [security model](https://duc-ph.github.io/ray-vast/security/).

## Contributing

Read [CONTRIBUTING.md](https://github.com/duc-ph/ray-vast/blob/main/CONTRIBUTING.md) for the tests and the docs build.

## License

MIT. See [LICENSE](https://github.com/duc-ph/ray-vast/blob/main/LICENSE).
