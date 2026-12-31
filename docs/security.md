# Security model

Read this page before you run a cluster with private data or valuable credentials.

## Summary

- **The vast host can read everything on its worker.** It has root access to the container.
- **A cluster is one trust group.** Every node holds the same token and trusts the same CA. An attacker who controls one node controls the cluster.
- **Your code is trusted.** A task can read the secrets of the node where it runs, also on the head.
- TLS encrypts the Ray traffic between nodes, and every Ray call needs the token. The [metrics port](#the-metrics-are-not-encrypted) has no TLS, and with `provider.metrics: true` it needs no token.
- The ports of a worker are open to the internet. AWS security groups protect the head.

## What ray-vast protects

| Threat | Protection |
|---|---|
| Someone on the internet or a co-tenant reads or changes Ray traffic | TLS on all Ray connections. |
| Someone calls Ray, or runs a job | Every Ray call needs the token. The HTTP agents of Ray listen on 127.0.0.1 only. The head reads the agents of a worker through TLS, and the worker accepts only the certificate of the head. The head destroys a worker whose agent answers without the token. |
| Someone reads the rental request or the container log on vast | They hold no cluster secret. The request holds a one-time join token, and the [registry login](#the-registry-login-goes-to-every-host) of a private image. |
| A stranger joins the cluster | The head accepts only an instance that it rented, from the IP of that instance, with its join token, once. |
| A fake head sends code to a worker | The worker checks the SHA-256 of the code and of the CA. |
| A co-tenant attacks the container network | The head refuses a host whose container has `NET_RAW` or `NET_ADMIN`, or shares its network namespace. |
| An attack from the internet on the head | The security groups let in SSH from your IP, and TCP from the worker IPs. The dashboard, Prometheus and Grafana listen on 127.0.0.1 only. |
| Another machine answers in place of the head | `up` makes the SSH host key of the head. Each SSH connection checks it. |
| Someone steals the AWS credentials of the head | The role can only read EC2 and change the rules of ray-vast security groups. Read [The head role](reference/iam.md#the-head-role). |

## What a malicious vast host can do

A malicious host can:

- read the cluster token, the node key, the vast key of its own instance, and any credential that your jobs send to the worker;
- read the registry login of a private image, and the image;
- read and change your data and your results on that worker;
- join the cluster as a valid node and run code on other nodes, also on the head. There it can read your full vast API key.

ray-vast cannot stop this. Do not send a secret to a cluster if you cannot afford to lose the secret.
Use credentials with minimal rights for your jobs.

`verified: {eq: true}` and `datacenter: {eq: true}` in the offer query make a bad host less likely. They do not stop a bad host. ray-vast does not add them for you.

## Known risks

### An image or a cluster YAML from somebody else is code that you trust

The head runs `provider.image` next to your vast key. The cluster YAML chooses this image, and the hosts that you rent. Read both before `up`.

### A task can read the head credentials

`CPU: 0` on the head does not stop a task with `num_cpus=0`. By default, the driver of a job also runs on the head.
This code can read the vast key, the CA key, the cluster token and the registry login. Run only code that you trust.

### Full vast account key on the head

The head holds your full vast API key. A thief who reaches the head can:

- spend your credit;
- destroy or reach every instance of the account, also instances outside this cluster;
- read the account and change its SSH keys;
- control the cluster.

If you think that the key leaked, replace it in the vast console.

### Worker IPs can reach every TCP port of the head

The security groups let each worker IP connect to all TCP ports of the head, also SSH. Other renters on the same host use the same IP.
The SSH key, TLS and the token protect these ports. There is one exception: with [`provider.metrics: true`](reference/configuration.md#providermetrics), the Ray metrics ports (6382, 44217, 44227) have no authentication.

### A host keeps its access until `down`

A host that was a worker knows the cluster token and has a valid node key, also after its worker ends. If you suspect a host, run `ray-vast down` and `ray-vast up`. The new cluster has new keys and a new token.

### Worker ports are open to the internet

vast has no firewall. All mapped ports of a worker (at most 64) are open on the public IP of the host.
A flood of traffic can stop single workers.

### The metrics are not encrypted

The metrics port of each worker has no TLS. With Ray 2.61, it needs the cluster token by default. With an older Ray, it is always open. Do not read it over the internet, because your request would show the token.

With `provider.metrics: true`, the port has no authentication, so that Prometheus does not send the token over the internet. Anyone on the internet can read the port. It shows the use of CPU, GPU, memory and disk, and the names of your tasks and actors. It holds no key and no token.
It also shows the metrics that your code makes with `ray.util.metrics`. Do not put private data in their names or tags.

Prometheus on the head reads these ports. Then these risks also apply:

- Anyone on the network path, and the host of a worker, can change the values. So a chart can be wrong, or stop.
- Prometheus and Grafana have no login. A person with SSH access to the head, and code that runs on the head, can read all metrics.
- The two containers can read the logs of Ray and of your jobs, and the `env_vars` of a `runtime_env`.

### Job credentials go to every worker

The `env_vars` of a `runtime_env` go to every worker that runs the job. Do not use your main credentials. Use a separate IAM user with rights for one S3 prefix only.

### The registry login goes to every host

For a private image, each host that you rent gets the registry login to pull the image. This includes a host that never becomes a worker.
The head also keeps the login, in files with mode 600, until `down`.

- Use a token that can only read. Limit it to the one repository if the registry allows it.
- Delete the token in the registry when you do not need it any more.

### The join token is visible in your vast account

Your vast key, each of your vast instances, and the host of the candidate can read the join token. The token works for one instance, from one IP, once.

### A task can destroy its worker

A task can read the vast key of its own instance (`CONTAINER_API_KEY`). The key can destroy this instance.

### `breakpoint()` opens a port without a login

If the image has `debugpy`, a `breakpoint()` in a task opens a debugger port that needs no login. Do not leave a `breakpoint()` in your code.

### Ray sends usage statistics

Ray sends usage statistics to the Ray project by default. To turn this off, add this line to the Dockerfile of [your own image](how-to/node-types.md#your-own-image):

```dockerfile
ENV RAY_USAGE_STATS_ENABLED=0
```

### vast puts your SSH keys in each container

vast writes the SSH keys of your account to `/root/.ssh/authorized_keys` of every instance. If your image runs sshd, the holders of these keys can log in. ray-vast does not use SSH on workers.

## Report a problem

Report a vulnerability in private, with [GitHub private vulnerability reporting](https://github.com/duc-ph/ray-vast/security/advisories/new).

Report other problems in the [GitHub issues](https://github.com/duc-ph/ray-vast/issues). Do not put a key, a token or another secret in an issue.
