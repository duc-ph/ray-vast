# Configuration

The cluster file is a Ray cluster YAML with extra fields.

Examples are in the package, in `ray_vast/examples/`: `gpu-24gb.yaml`, `gpu-80gb.yaml` and `cpu-heavy.yaml`. [Getting started](../getting-started.md#4-write-a-cluster-yaml) shows one with all fields.

## Top level

| Field | Type | Default | Meaning |
|---|---|---|---|
| `cluster_name` | string | required | 1 to 40 characters: letters, digits, `_` and `-`. It starts with a letter or digit. |
| `max_workers` | integer | the sum of `max_workers` of the worker types | Ray field. The most workers in the cluster. A worker type without `max_workers` counts as 0. |
| `idle_timeout_minutes` | number | none | Ray field. Ray removes a worker after it is idle for this time. Without this field, idle workers stay and cost money until `ray-vast down`. |
| `head_node_type` | string | required | The name of the head entry in `available_node_types`. |
| `available_node_types` | mapping | required | The head type and the worker node types. |

ray-vast ignores the Ray fields `auth`, `file_mounts`, `setup_commands`, `initialization_commands` and the other command lists. To install packages, read [Your own image](../how-to/node-types.md#your-own-image) and [Install packages with `runtime_env`](../libraries/jobs.md#install-packages-with-runtime_env).

## `provider`

| Field | Type | Default | Meaning |
|---|---|---|---|
| `image` | string | required | Docker image for the head and the workers. Read [Use GPU images](../how-to/node-types.md#use-gpu-images). |
| `image_login_env` | string | not set | For a private image only: the name of the variable that holds the registry login. Do not put the login itself in the YAML. Read [Use a private image](../how-to/node-types.md#use-a-private-image). |
| `max_dollars_per_hour` | number above 0 | required | Limit for the sum of `dph_total` over all workers and candidates, with the price of their disks. Read [Set a budget](../how-to/control-cost.md#set-a-budget). |
| `candidate_factor` | integer | `2` | The most instances that the provider rents for each worker that Ray asks for. Read [Rent fewer candidates](../how-to/control-cost.md#rent-fewer-candidates). |
| `metrics` | boolean | `false` | `true` shows time-series charts in the Ray dashboard. Read [`provider.metrics`](#providermetrics). |

ray-vast sets `type`, `module` and `disable_node_updaters` itself. Do not set them.

The vast API key is not a field of the YAML. Read [Environment variables and `.env`](cli.md#environment-variables-and-env).

### `provider.metrics`

With `metrics: true`, Prometheus and Grafana run in two more containers on the head. The Ray dashboard then shows the metrics of all nodes as time-series charts.

- Set the field before `up`. To change it, run `ray-vast down` and `ray-vast up`.
- The charts appear about a minute after `up` ends.
- Prometheus keeps the data for at most 3 days, and about 2 GB. `down` deletes the data.
- The two containers use up to 1 GB of memory each. Their images use about 2.4 GB of disk.
- Anyone on the internet can read the metrics ports of the workers. The metrics travel without encryption, and Grafana has no login. Read [The metrics are not encrypted](../security.md#the-metrics-are-not-encrypted).

## `available_node_types`: the head

```yaml
head:
  resources: {CPU: 0}
  node_config:
    region: us-west-2
    # instance_type: t3.large
```

| Field | Type | Default | Meaning |
|---|---|---|---|
| `resources` | mapping | required | Must be `{CPU: 0}`. |
| `node_config.region` | string | required | AWS region of the EC2 head. |
| `node_config.instance_type` | string | `t3.large` | EC2 instance type of the head. It must be an x86_64 type. |

## `available_node_types`: worker types

| Field | Type | Default | Meaning |
|---|---|---|---|
| `resources.CPU` | whole number ≥ 0 | required | The number of Ray CPUs of each worker. The offer must have at least this many effective cores. |
| `resources.GPU` | whole number ≥ 0 | required | Exact. The offer must have exactly this many GPUs. |
| `min_workers` | integer | Ray default | Ray field. The fewest workers of this type. |
| `max_workers` | integer | Ray default | Ray field. The most workers of this type. |
| `node_config.offer_query` | mapping | required | Which vast offers the type can rent. |
| `node_config.disk_gb` | number | `50` | Disk size of the instance, in GB. |

Read [CPU and GPU](../how-to/node-types.md#cpu-and-gpu).

## `offer_query`

`offer_query` is a YAML mapping in the vast API JSON form. Each key is a vast offer field. Each value is a mapping from an operator to a value.

| Operator | Meaning | Value |
|---|---|---|
| `eq`, `neq` | equal, not equal | one value (not a list or a mapping) |
| `gt`, `gte` | greater than, greater than or equal | one value |
| `lt`, `lte` | less than, less than or equal | one value |
| `in`, `notin` | in the list, not in the list | a list |

The `vastai search offers` query syntax does not work here.

`gpu_ram`, `cpu_ram` and `gpu_total_ram` are in MB. For 24 GB, write `24000`. A value below 1000 is an error.

ray-vast does not check the field names. For an unknown field, `monitor.log` shows the vast error "is not a valid search key" each time Ray tries to add a worker.

### Added fields

ray-vast adds these fields to each offer query. Your own value for `cpu_cores_effective` or `direct_port_count` must be at least as strict. Your own value for `num_gpus` or `rentable` must be the same.

| Field | Added value |
|---|---|
| `num_gpus` | `eq: <GPU>` |
| `cpu_cores_effective` | `gte: <the larger of CPU and 5>` |
| `direct_port_count` | `gte: <10 + the smaller of CPU and 54>` |
| `rentable` | `eq: true` |

So each worker can run at least `CPU` processes at once, for `CPU` up to 54.

ray-vast does not add `verified` or `datacenter`. Read [Keep verified and datacenter in the offer query](../how-to/node-types.md#keep-verified-and-datacenter-in-the-offer-query).

### Offer fields

These are the most useful fields. The [vast API](https://docs.vast.ai/api-reference/search/search-offers) accepts more.
The units are the units of the API. They are not always the units of the `vastai` CLI.

GPU:

| Field | Type | Meaning |
|---|---|---|
| `gpu_name` | string | The GPU model as vast writes it, with spaces. For example `RTX 4090`, `H100 SXM`, `A100 PCIE`. |
| `gpu_arch` | string | `nvidia` or `amd`. |
| `gpu_ram` | number | The memory of one GPU, in **MB**. |
| `gpu_total_ram` | number | The memory of all GPUs of the offer, in **MB**. |
| `compute_cap` | integer | CUDA compute capability × 100. For example `890` is 8.9. |
| `dlperf` | number | vast's deep learning speed score. |
| `total_flops` | number | FP32 TFLOPS of all GPUs, without tensor cores. |
| `bw_nvlink` | number | NVLink bandwidth. `0` means no NVLink. |
| `gpu_frac` | number | The GPUs of the offer divided by the GPUs of the machine. `1` means the full machine. |
| `pcie_bw` | number | Bandwidth from the CPU to the GPU, in GB/s. |
| `cuda_max_good` | number | The highest CUDA version that the driver supports. For example `12.8`. |
| `driver_version` | integer | The driver version as one number: major × 1000000 + minor × 1000 + patch. For example `570133007` is 570.133.07. |

CPU and memory:

| Field | Type | Meaning |
|---|---|---|
| `cpu_cores_effective` | number | The virtual CPUs that the instance gets. |
| `cpu_cores` | integer | The virtual CPUs of the machine. |
| `cpu_ghz` | number | CPU clock speed, in GHz. |
| `cpu_ram` | number | System memory of the instance, in **MB**. |
| `cpu_arch` | string | `amd64` or `arm64`. |
| `cpu_name` | string | The CPU model. |

Disk:

| Field | Type | Meaning |
|---|---|---|
| `disk_space` | number | Free disk space, in GB. |
| `disk_bw` | number | Disk read bandwidth, in MB/s. |

Network:

| Field | Type | Meaning |
|---|---|---|
| `inet_down` | number | Download speed, in Mb/s. It sets the [pull limit](../how-to/node-types.md#image-size-and-the-pull-limit). |
| `inet_up` | number | Upload speed, in Mb/s. A fast network moves Ray objects between hosts sooner. |
| `inet_down_cost` | number | Download traffic price, in $/GB. |
| `inet_up_cost` | number | Upload traffic price, in $/GB. |
| `direct_port_count` | integer | Open ports on the router of the host. |
| `static_ip` | boolean | `true` if the IP address is stable. When the IP address of a worker changes, ray-vast destroys the worker. Use this field for long jobs. |

Host:

| Field | Type | Meaning |
|---|---|---|
| `verified` | boolean | `true` if vast verified the machine. |
| `datacenter` | boolean | `true` if the host is a datacenter. |
| `reliability` | number | vast's reliability score of the machine, from 0 to 1. |
| `duration` | number | The longest rental time that the host allows, in **seconds**. |
| `geolocation` | string | Two-letter country code. Use `eq`, `neq`, `in` or `notin`. For example `{in: [US, CA]}`. |
| `machine_id` | integer | The machine. Use `notin` to skip a machine. |
| `host_id` | integer | The host account. Use `notin` to skip a host. |

Price:

| Field | Type | Meaning |
|---|---|---|
| `dph_total` | number | Price of the instance, in $/hour. The provider adds the price of `disk_gb` and rents the cheapest offers first. A filter on this field compares the price without the disk. |
| `dlperf_per_dphtotal` | number | `dlperf` for each $/hour. |
| `storage_cost` | number | Disk price, in $/GB/month. |
