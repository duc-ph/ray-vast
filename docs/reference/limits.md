# Limits

## At most 54 processes at once on a worker

A worker runs at most 54 Ray processes (tasks and actors) at the same time. A worker with fewer CPU cores or ports runs fewer. Read [Many tasks or actors](../libraries/many-tasks.md).

## No multi-node Ray Train

PyTorch DDP over 2 or more workers does not work, with NCCL or with Gloo. They open connections on random ports, and vast does not open these ports.
The job fails after about 3 minutes with `DistNetworkError` or `DistStoreError ... 1/2 clients joined`. RLlib learners on 2 or more workers hang for the same reason.

Use one worker with many GPUs: a node type with `GPU: 2` or more.

## Only some ports of a worker are open

A library that opens its own connections between workers on other ports does not work. Keep that work on one worker.

## Checkpoints need cloud storage

Ray Tune and Ray Train write checkpoints to `storage_path`. The default is a local path. Ray refuses it on a cluster with more than one node: `A local path on the head node is not accessible by worker nodes`.

Set `storage_path` to a cloud bucket, and [give the job credentials](../libraries/jobs.md#pass-credentials-to-the-job) for it.

## One worker on an IP without hairpin NAT

Two workers can have the same public IP: two containers on one host, or two hosts behind one router. They reach each other only if the router supports hairpin NAT. About one third of the hosts do not have it.
On such an IP, the cluster has one worker only. The provider rents other hosts for the other workers.

## About 299 worker IPs

Each worker IP needs a rule in one of the 5 security groups of the head. The default AWS quota is 60 rules for each group.
For a bigger cluster, raise the quota "Inbound or outbound rules per security group" in AWS Service Quotas. ray-vast is not tested with this many workers.

## The head does not recover

ray-vast does not restart a stopped head. A reboot of the EC2 instance also ends the cluster. Read [When the head dies](../explanation/architecture.md#when-the-head-dies).

## Certificates do not renew

The certificates of a cluster are valid for 365 days. Before they expire, run `ray-vast down` and `ray-vast up`.

The [login of a private image](../how-to/node-types.md#the-registry-login-does-not-renew) does not renew either.

## Traffic goes over the public internet

Large objects move between hosts at about 3 to 30 MB/s. The rate depends on the hosts.

## Tested only with Ray 2.61

`up` warns if the image has another Ray version.

## x86_64 only

The head and the workers must be x86_64. Do not use a Graviton `instance_type` such as `t4g`.

## Some Ray commands do not work

`ray up`, `ray down`, `ray attach`, `ray exec`, `ray rsync-*` and the Ray client (`ray://`) do not work. Read [Commands: Ray and ray-vast](../libraries/jobs.md#commands-ray-and-ray-vast).
