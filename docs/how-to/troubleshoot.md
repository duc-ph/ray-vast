# Find logs and troubleshoot

## Where the logs are

| Log | How to read it |
|---|---|
| Head log (`monitor.log`): rentals, enrollments, and the reason for each end of an instance | `ray-vast attach cluster.yaml`, then `sudo docker exec ray-vast-head cat /tmp/ray/session_latest/logs/monitor.log` |
| All output of the head container | `ray-vast attach cluster.yaml`, then `sudo docker logs ray-vast-head` |
| Ray logs of the workers | The Ray dashboard, **Logs** tab |
| Start of a worker, before Ray | `vastai logs <instance id>`, or the vast console. Only while the instance exists. |
| Job output | `ray job logs <job id>`, or the dashboard |

`monitor.log` has two Ray warnings every 5 seconds: `Dropping the empty legacy field head_node` and `worker_nodes`. They are not errors.

## A worker never arrives

1. Run `sudo docker exec ray-vast-head ray status` on the head. Look at "Pending" and "Recent failures".
2. If it shows `LaunchFailed`, read the next section.
3. If not, look in `monitor.log` for `enroll refused` and `ending instance`. These lines give the reason why a host failed. The provider then rents another host. Some failures are normal.
4. If the reason is `not running with an IP after <seconds> s`, the pull of the image was too slow. Read [Image size and the pull limit](node-types.md#image-size-and-the-pull-limit).
5. If the reason is `not enrolled 60 s after running`, the image can be the cause. Read [Your own image](node-types.md#your-own-image).

### `LaunchFailed` in `ray status`

The reason is in `monitor.log`:

| Text in `monitor.log` | Meaning | What to do |
|---|---|---|
| `no rentable offer matches the node type query` | No offer matches. | Make the offer query wider. |
| `every matching offer would pass max_dollars_per_hour` | The budget stops the rental. | Raise `max_dollars_per_hour`, choose cheaper GPUs, or wait for workers to end. |
| `slots in a row ended with no enrolled worker` | 3 workers in a row did not arrive. The provider stops this node type for 10 minutes. | Read the `enroll refused` and `ending instance` lines before it. Fix the cause. Often it is the image. |

### The registry refuses the login of a private image

The token expired or was deleted. `up` worked, but no new worker arrives. `monitor.log` has this line for each rental:

```text
ending instance <id> (machine <id>, ip None): "instance status 'loading': Error response from daemon: <reason>"
```

The reason is `<hidden: the text holds a secret>` if the error shows the token.
If vast reports no error, the line says `not running with an IP after <seconds> s`.

Read [The registry login does not renew](node-types.md#the-registry-login-does-not-renew).

### A worker is refused for no hairpin NAT

`monitor.log` has one of these lines:

```text
ending instance <id> (machine <id>, ip <ip>): 'no hairpin NAT on public IP <ip>, and a worker is already on it: workers on one IP could not reach each other'
create <n> x <node type>: skipped the offers on public IP <ip>: no hairpin NAT there, and a worker is already on it
```

The provider rents on other IPs. You do not have to do anything.
If the launch then fails with `no rentable offer matches the node type query`, make the offer query wider, or wait until the worker on that IP ends.
Read [One worker on an IP without hairpin NAT](../reference/limits.md#one-worker-on-an-ip-without-hairpin-nat).

### A worker is refused for its CPU or GPU count

`monitor.log` has one of these lines:

```text
ending instance <id> (machine <id>, ip <ip>): 'CPU: the container has <cores> cores, the node type declares <CPU> (at least 90% needed)'
ending instance <id> (machine <id>, ip <ip>): 'GPU count: the container has <n>, the node type declares <GPU>'
```

The container does not match the offer. The provider rents another host. You do not have to do anything.

If many hosts are refused for their CPU, lower `CPU`, or ask for more cores in the offer query, for example `cpu_cores_effective: {gte: <CPU + 2>}`.

## Jobs wait

- `max_dollars_per_hour` or `max_workers` can stop new workers.
- A worker runs a limited number of Ray processes at the same time. Tasks wait when it is full. Read the next section.

## A job hangs or an actor does not start

A worker without a free port cannot start a Ray process. Tasks wait. An actor hangs, or fails with an error that does not name the cause:

```text
Failed to startup worker after retrying 5 times
```

1. Look for a worker at its limit in `monitor.log`:

    ```bash
    ray-vast attach cluster.yaml
    # in the shell on the head:
    sudo docker exec ray-vast-head grep "process limit" /tmp/ray/session_latest/logs/monitor.log
    ```

2. In the dashboard, open the **Logs** tab and choose the worker. Look for `No available ports` in its `worker-*.err` files.

If you find one of them, use fewer processes at once. Read [Many tasks or actors](../libraries/many-tasks.md).

## A worker is at its process limit

`monitor.log` has this warning when a worker is full:

```text
WARNING ... worker slot-3-a1b2c3 (instance 27145501, ip 203.0.113.7) is at its process limit: 12 refused forks/threads (+12), pids 1279 of 1280, worker ports in use 14 of 14. Ray work on this worker can queue, hang or fail. See https://duc-ph.github.io/ray-vast/how-to/troubleshoot/#a-worker-is-at-its-process-limit
```

| Part | Meaning |
|---|---|
| `instance 27145501` | The vast instance ID. |
| `12 refused forks/threads (+12)` | The number of processes and threads that the container could not start, and the rise since the last warning. |
| `pids 1279 of 1280` | Processes and threads together, and the limit of the container. |
| `worker ports in use 14 of 14` | Each Ray process uses one port. When all are in use, new tasks and actors wait. |

What to do:

- **All ports in use, no refused forks, and the job makes progress:** the work queues. This is safe.
- **All ports in use, and the job hangs:** the job needs more processes at once than the worker has. Use [the general fix](../libraries/many-tasks.md#the-general-fix).
- **Refused forks or high pids:** too many threads or processes run. Use fewer threads in each task, for example a small `DataLoader` `num_workers`. Read [Threads](../libraries/many-tasks.md#threads).

Hosts with more cores have a higher limit. To rent them, raise `cpu_cores_effective` in the offer query.

## A multi-GPU job hangs at the first NCCL call

The cause is probably the GPU-to-GPU link of the host.

1. Set `NCCL_P2P_DISABLE=1` in the `runtime_env` `env_vars` of the job, and run the job again. This is slower, but it does not use the GPU-to-GPU link.
2. Or run the job on another host. Read [Avoid a host](#avoid-a-host).

## A multi-GPU job fails with `peer access is not supported between these two devices`

RLlib with 2 or more learners on one worker, or PyTorch DDP, can fail at the first NCCL call with this error:

```text
Cuda failure 217 'peer access is not supported between these two devices'
```

`NCCL_P2P_DISABLE=1` does not help here.

1. Set `NCCL_CUMEM_HOST_ENABLE=0` in the `runtime_env` `env_vars` of the job, and run the job again.
2. Or run the job on another host. Read [Avoid a host](#avoid-a-host).

## Avoid a host

1. Find the line `enrolled instance <id> (machine <id>, ip <ip>)` of the worker in `monitor.log`. It has the instance ID and the machine ID.
2. Run `vastai destroy instance <instance id>`. The autoscaler rents a new worker when the job needs one. It can be on the same host.
3. To exclude the host, add `machine_id: {notin: [<machine id>]}` to the offer query. Then run `ray-vast down` and `ray-vast up`.

## `ray job submit` fails with an authentication error

Run the `export RAY_AUTH_MODE=token RAY_AUTH_TOKEN_PATH=...` line that `ray-vast dashboard` printed, in the terminal where you run `ray job submit`.

## `ray-vast` cannot connect to the head

- `up` lets in SSH from the public IP that your laptop has at that time. If your IP changes, SSH times out. Add a rule for your new IP to the security group `ray-vast-<cluster_name>-0` (TCP 22, your IP /32).
- `attach` and `dashboard` need the SSH key that `up` made. Run them on the machine that ran `up`.
- `Host key verification failed` means that the machine that answers does not have the host key that `up` made. It is probably not the head. Try from another network.

## `ray-vast dashboard` cannot use the port

`cannot use port 8265 on this machine (Address already in use)` means that another program uses the port, for example a local Ray or the dashboard of another cluster. Choose another port:

```bash
ray-vast dashboard cluster.yaml --port 8266
```

Use the same port in the `--address` of `ray job submit`.

## The dashboard shows no charts

- `Time-series charts are hidden` means that the cluster runs without [`provider.metrics`](../reference/configuration.md#providermetrics).
- `bind [127.0.0.1]:3000: Address already in use` from `ray-vast dashboard` means that another program uses port 3000 on your laptop. Stop it, and run `ray-vast dashboard` again.

## `up` fails

After a failed `up`, run `ray-vast down cluster.yaml`. Then correct the cause and run `up` again.

| Error | What to do |
|---|---|
| ``cluster <name> already exists; use `ray-vast down` first`` | A head with this cluster name, or `~/.ray-vast/<cluster_name>.json`, exists. Run `ray-vast down cluster.yaml`. |
| `the head image build failed while installing ray-vast==<version> from PyPI` | Read the build output below the message. The version is not on PyPI, PyPI is not reachable, or the pull of `provider.image` failed. For a private image, read [Use a private image](node-types.md#use-a-private-image). |
| `provider.<field> is not a field of the cluster YAML` | Remove the field. If the YAML is from somebody else, [do not trust it](../security.md#an-image-or-a-cluster-yaml-from-somebody-else-is-code-that-you-trust). |
| `provider.image_login_env must be the name of an environment variable` | Put the name of the variable in the field, not the login. |
| `provider.image_login_env: the variable that it names must be set` | The variable is empty, or its value does not have the form `-u <user> -p <token> <registry>`. An empty token means that the command that makes the token failed. |
| `the login to the registry <registry> as the user <user> failed` | Often the token expired or is for another registry. Set the variable to a new login. |
| `region <region> has no default VPC` | Run `aws ec2 create-default-vpc --region <region>`. |
| `the IAM policy ray-vast-head-boundary does not exist ... these credentials cannot create it` | An admin creates the policy once. Read [The boundary policy](../reference/iam.md#the-boundary-policy). |
| `no AWS credentials. Put AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY in .env` | Read [Set up AWS](../getting-started.md#aws-setup). Run `ray-vast` in the directory of `.env`. |
| `no vast key: put VAST_API_KEY in .env in the current directory, or set VAST_API_KEY` | Read [Save the vast API key](../getting-started.md#3-save-the-vast-api-key). Run `ray-vast` in the directory of `.env`. |
| `AWS error ...` and `The AWS user lacks a permission` | Read [AWS permissions](../reference/iam.md). |
| `the image check printed no single RAYVAST_IMAGE_INFO ... line` | The image has no Python with `ray`, or its `ENTRYPOINT` does not run the command. Read [Your own image](node-types.md#your-own-image). |

## The head stopped

`attach` and `dashboard` fail with `no running head for cluster <name>`, or the dashboard and `ray status` do not answer.

Run `ray-vast down`, because the head and some workers can still cost money. Then run `ray-vast up`. Read [When the head dies](../explanation/architecture.md#when-the-head-dies).
