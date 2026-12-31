# Control cost

You pay vast for the workers and AWS for the head.

## Set a budget

`provider.max_dollars_per_hour` limits the hourly price (`dph_total`) of all workers and candidates together. The provider does not rent above it.
`dph_total` includes the disk of `disk_gb`.
A candidate is an instance that is rented but not yet a worker.

```yaml
provider:
  max_dollars_per_hour: 3.0
```

When the budget stops a rental, jobs wait and the autoscaler tries again later. Read [`LaunchFailed` in `ray status`](troubleshoot.md#launchfailed-in-ray-status).

The limit is for one cluster, per hour. It is not a limit on the total spend. It does not include the head, or the traffic that some hosts bill for each GB (`inet_down_cost`, `inet_up_cost`).

## Remove idle workers

`idle_timeout_minutes` sets how long an idle worker stays. A short timeout saves money. A long timeout keeps the workers ready for the next job. Without this field, idle workers stay until `ray-vast down`.

`min_workers` keeps that many workers of a node type running at all times, also when they are idle. Use `min_workers: 0` to pay only when jobs run.

`max_workers` limits the workers of the cluster or of one node type.

## Rent fewer candidates

By default, the provider rents up to 2 candidates for each worker that Ray asks for, because some hosts fail. It destroys the extra ones after the workers arrive. An extra candidate usually costs a few cents, and more for expensive GPUs.

With `provider.candidate_factor: 1`, it rents no extra candidate. Then a worker arrives later when a host fails.

## The EC2 head

The head runs until you run `ray-vast down`. The default `t3.large` costs about $0.08 per hour in `us-west-2`, plus a 60 GB disk.
Change the type with `node_config.instance_type` of the head node type.

## Always run `down`

```bash
ray-vast down cluster.yaml
```

Run it also after a failed `up`, and [when the head is lost](../explanation/architecture.md#when-the-head-dies). The output must end with `left: nothing`. If it does not, read [Clean up after a failure](clean-up.md).

To check what runs, look at the vast console or run `vastai show instances`. The instances of a cluster have the label `ray-vast:<cluster_name>`.
