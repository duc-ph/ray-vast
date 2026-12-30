# Choose node types and GPU images

A node type is a named class of workers. It has fixed Ray resources and one offer query.
The offer query tells the provider which vast offers it may rent.

## Write a node type

```yaml
available_node_types:
  gpu24:
    resources: {CPU: 8, GPU: 1}
    min_workers: 0
    max_workers: 4
    node_config:
      disk_gb: 80
      offer_query:
        verified: {eq: true}                # highly recommended: keep these two lines
        datacenter: {eq: true}
        gpu_ram: {gte: 24000, lte: 32000}   # MB
        dlperf: {gte: 40}
        inet_down: {gte: 500}
```

The fields, the operators and the offer fields are in [Configuration](../reference/configuration.md#offer_query).
Make `disk_gb` large enough for the image and your data.

The provider rents the cheapest matching offers first. A narrow offer query may match no offer.

## Keep verified and datacenter in the offer query

ray-vast does not add `verified` or `datacenter`. We highly recommend both in every node type.

About 1 in 10 unverified hosts does not start, and about 1 in 4 has closed ports. Half of the hosts that lost their verification do not start. For verified hosts, both rates are about 2 % or less.
A host that fails costs a retry, and the worker arrives later. The two fields also make a [malicious host](../security.md#what-a-malicious-vast-host-can-do) less likely.

## CPU and GPU

- `GPU` is exact. The offer must have exactly this many GPUs.
- `CPU` is the number of Ray CPUs of each worker, and the minimum of effective cores of the offer. A host with more cores gives no more Ray CPUs. To use more cores, declare a larger `CPU`.
- vast gives a container 0.96 × the effective cores of the offer. For example, an offer with 8 effective cores gives 7.68 cores. Ray still gets 8 CPUs.
- A worker runs at most 54 processes at once. If `CPU` is above 54, use `num_cpus` above 1 for your tasks and actors. Read [Many tasks or actors](../libraries/many-tasks.md).

To make one node type for each CPU size, give each one a range, for example `cpu_cores_effective: {gte: 8, lt: 16}` with `CPU: 8`, and `{gte: 16, lt: 32}` with `CPU: 16`.

## Choose a GPU by memory and speed

`GPU: 1` alone is not enough. A GTX 1080 and an H100 are very different.
Set a `gpu_ram` range and a `dlperf` minimum.

- The GPU memory tiers in the vast market are 8, 12, 16, 24, 32, 48, 80, 96 and 140+ GB. The speed can be very different inside one tier.
- `dlperf` is the deep learning speed score of vast. Do not use `total_flops`: it ignores the tensor cores.

## Use GPU images

One Docker image runs on the head and on every worker. You set it in `provider.image`. On the head, `ray-vast up` adds the ray-vast package to it.

| Image | Use |
|---|---|
| `rayproject/ray:2.59.0-py311-gpu` | GPU workers. About 18 GB. |
| `rayproject/ray:2.59.0-py311-cpu` | CPU only. Smaller and faster to pull. |

### Your own image

Build your image from a Ray image, and add your packages:

```dockerfile
FROM rayproject/ray:2.59.0-py311-gpu
RUN pip install --no-cache-dir torch transformers
```

Push it to a registry, for example Docker Hub or AWS ECR. Set `provider.image` to its name.

An image with another base must have:

- Ray 2.59, the only tested version;
- `sh` and `pip`;
- a Python that can `import ray`: `python3` or `python` on `$PATH`, `/home/ray/anaconda3/bin/python`, `/opt/conda/bin/python`, `/usr/local/bin/python3` or `/usr/bin/python3`;
- no `ENTRYPOINT`, or an `ENTRYPOINT` that ends with `exec "$@"`, so that it runs the container command.

It does not need sshd.

### Use a private image

The head and the vast hosts pull the image with a registry login. Put the login in a variable, and the name of the variable in `provider.image_login_env`:

```yaml
provider:
  image: <user>/<repository>:<tag>
  image_login_env: IMAGE_LOGIN
```

The value of the variable has the form `-u <user> -p <token> <registry>`. All three parts are required.
Set it in the environment or in `.env`, in the directory where you run ray-vast.

The hosts that you rent can read the login, so use a read-only token. Read [The registry login goes to every host](../security.md#the-registry-login-goes-to-every-host).

#### The registry login does not renew

The cluster uses the login that `up` read, until `down`. When the token expires, no new worker can start on a host that must pull the image. The workers that run already continue.
Use a token that is valid for longer than the cluster runs. To use a new token, set the variable again, and run `ray-vast down` and `ray-vast up`.

#### Docker Hub

1. In the Docker Hub account settings, make a personal access token with the permission **Read-only**. Choose an expiration date after the end of your cluster. This token can read all repositories of the account. An organization access token can be limited to some repositories.
2. Add the login to `.env`:

    ```text
    IMAGE_LOGIN=-u <Docker Hub user> -p <token> docker.io
    ```

3. Run `ray-vast up cluster.yaml`.

#### AWS ECR

An ECR token expires after 12 hours. Plan to run the cluster for less time than that.

1. Make an IAM user or role that can only pull this repository. It needs `ecr:GetAuthorizationToken` on `*`, and `ecr:BatchGetImage` and `ecr:GetDownloadUrlForLayer` on the repository. The ECR token has the same ECR rights as this user or role.
2. Make a token with the AWS profile of this user or role, in the terminal where you run ray-vast:

    ```bash
    export IMAGE_LOGIN="-u AWS -p $(aws ecr get-login-password --region <region> --profile <pull profile>) <account id>.dkr.ecr.<region>.amazonaws.com"
    ```

3. Set `provider.image` to `<account id>.dkr.ecr.<region>.amazonaws.com/<repository>:<tag>`.
4. Run `ray-vast up cluster.yaml` in the same terminal. Make a new token before each `up`.

### Image size and the pull limit

A worker must pull the image within a time limit: `2 × size in GB × 8000 / inet_down` seconds, but at least 5 and at most 15 minutes. After this time, the provider destroys the candidate and rents another host.
You cannot set the limit. For a large image, add `inet_down: {gte: 500}` to the offer query. The 18 GB GPU image can take several minutes to pull.
