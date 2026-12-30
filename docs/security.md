# Security model

This page tells what ray-vast protects, from whom, and what it does not protect.
Read the known gaps before you run a cluster with private data or valuable credentials.

For the mechanisms, read [Enrollment and the join token](explanation/architecture.md#enrollment-and-the-join-token) and [Worker life cycle and the watchdog](explanation/architecture.md#worker-life-cycle-and-the-watchdog).

## Summary

- A cluster is one trust group. Every node holds the same token and the same CA. If an attacker controls one node, the attacker controls the cluster.
- TLS encrypts the traffic between nodes. Every Ray call needs the token.
- The vast host that runs a worker has root access to the worker container. The host can read all data that you send to the worker.
- vast has no firewall. All worker ports are open to the internet. AWS security groups protect the head.

## Assets

| Asset | Where it is | Who can read it |
|---|---|---|
| CA key | Head only, mode 600 | Anyone with access to the head |
| Cluster token | Head and every worker | Any code on a node, including your own tasks |
| Node key and cert | The node, mode 600 | Any code on that node |
| vast account API key | Head, mode 600 | Anyone with access to the head |
| SSH key of the head (one EC2 key pair for each cluster) | Your laptop: `~/.ray-vast/<cluster_name>/ssh_key.pem`, mode 600. `down` deletes it and the key pair. | Your laptop user |
| Join token (one for each candidate) | Provider memory; the instance env until enrollment | Read "The join token in the env" |
| `CONTAINER_API_KEY` (vast key of one instance) | Worker: the bootstrap's memory and the instance env | Read "`CONTAINER_API_KEY` is readable by tasks" |
| Registry login of a private image | Head, in two files with mode 600; vast, which gets it with each rental | Anyone with access to the head; vast; every host that you rent |
| Job credentials (`runtime_env` `env_vars`) | Every worker that runs the job | Any code on those workers |

## Threats and defenses

**Someone reads the rental request or the container log on vast**

- The container command and the log hold no secrets.
- The env holds only public values and the one-time join token.
- For a private image, the request also holds the registry login, in its own field `image_login`. ray-vast does not put the login in the env or in the command.
- ray-vast never logs `instance_api_key` from the create answer.

**A fake head, or a man in the middle, sends a changed bootstrap or CA**

- The bootloader checks the SHA-256 of the bootstrap.
- The bootstrap pins the CA by its SHA-256.
- The bootstrap refuses a PEM with more than one certificate. It builds the PEM again from the hashed DER.
- All later calls verify the head: the chain and the IP SAN.

**A stranger enrolls as one of your candidates**

- The head accepts `/enroll` only for a known candidate, from its public IP, with its join token, and only once.

**A stranger kills your candidates with junk `/enroll` calls**

- A refusal before a valid join token destroys nothing.

**A worker sends heartbeats or reports for another instance**

- ray-vast binds each node certificate to its instance: an IP SAN and the URI SAN `rayvast:instance/<id>`.
- Port B checks both.

**A host or a co-tenant sniffs or spoofs traffic on the Docker bridge**

- TLS and the token protect the traffic.
- Co-tenants share the bridge (172.17.0.0/16). They can reach every Ray port.
- So the host checks run on each host. They refuse a container with NET_RAW or NET_ADMIN in `CapBnd`.

**A host with a wrong egress IP, closed ports or a shared network namespace**

- The host checks and the port check refuse the candidate.
- The provider destroys the candidate and puts the host on the blocklist.

**Anyone runs commands through the job agent**

- All nodes use `RAY_AUTH_MODE=token`.
- Both agent HTTP ports listen on 127.0.0.1 only.
- After start, each worker checks that both ports answer 401 without the token. If the check fails, the worker destroys itself.

**An attack from the internet on the head**

- The security groups of the head allow SSH from your IP only.
- They allow the Ray ports and the head server ports from worker IPs only.
- The dashboard binds to 127.0.0.1. `ray-vast dashboard` uses an SSH tunnel.
- With `provider.metrics: true`, Prometheus and Grafana also bind to 127.0.0.1 only. The internet and the workers cannot connect to them.

**Someone uses a stolen head credential on AWS**

- The IAM role of the head can only change the rules of the 5 security groups of the cluster, and describe EC2.
- The role has the permissions boundary `ray-vast-head-boundary`. The role can never do more than the boundary allows: describe EC2, and change the rules of security groups with the tag `ray-vast-cluster`. This stays true if someone changes the role policy.
- A restricted user with the policy `ray-vast-user` can make a head role only with this boundary. Read [AWS permissions](reference/iam.md).

**A worker that the head no longer controls keeps running and costs money**

- The watchdog destroys its own instance after 5 minutes with no heartbeat, on a 403 answer, and on signals.
- The watchdog never exits without a destroy of its instance.

**A dishonest host**

- ray-vast does not add `datacenter` or `verified` to the offer query. We highly recommend `datacenter: {eq: true}` and `verified: {eq: true}` in every node type. The example YAMLs have them.
- These two fields make a bad host less likely. They do not stop a bad host. Read the next section.

## What a malicious vast host can do

A host has root access to the container. A malicious host can:

- read the join token, the cluster token, the node key and cert, `CONTAINER_API_KEY`, and any credential that your jobs send to the worker;
- read the registry login of a private image, because the host pulls the image, and read the image itself;
- read and change your data and your results on that worker;
- join the cluster as a valid node and run code on other nodes, as any node can.

ray-vast cannot stop this. Do not send a secret to a cluster if you cannot afford to lose the secret. Use credentials with minimal rights for your jobs.

## Known gaps (documented risks)

### The join token in the env

vast shows the env in the instance metadata. So these parties can read the join token:

- your vast account key;
- any `CONTAINER_API_KEY` of your account, that is, your own workers (they already hold the cluster token);
- the host of the candidate (it has root access there anyway).

Co-tenants and the internet cannot read the token.
The token is valid for one instance, from one IP, for one enrollment.
The token stays readable in `/proc/1/environ` of the worker. This is harmless, because the head accepts the token only once.

### Full vast account key on the head

The head holds your full vast account API key. The key has no scope.
A scope would give little protection, because vast adds fixed rights to every key. These rights let the key read the account, list all instances, and change the SSH keys of the account.

A thief who reaches the head can:

- spend your credit;
- destroy or reach every instance of the account;
- read the account;
- control the cluster.

If you think that the key leaked, replace it in the vast console.

### A task can read the head credentials

A task can run on the head. `CPU: 0` on the head does not stop a task with `num_cpus=0`.
Such a task can read the head credentials, including the vast key, the CA key and the registry login of a private image. Run only code that you trust on this cluster.

### `CONTAINER_API_KEY` is readable by tasks

Ray runs as the same user as the bootstrap (PID 1). So a Ray task can read `CONTAINER_API_KEY` from `/proc/1/environ`.

- The key can destroy its own instance, and nothing else. A task already has more: the token and the node cert.
- A task can also send `TERM`, `INT` or `HUP` to PID 1. Then the bootstrap destroys the instance.
- The kernel drops `SIGKILL` to PID 1 from inside the container.
- The bootstrap removes the key from the Ray environment. So the key does not go into logs by accident.

### One compromised node means a compromised cluster

All nodes share the token and the CA. Ray has no permissions for each node. A node with the token can call any Ray API on any node.

### The metrics port has no authentication

The metrics port (Prometheus export) answers HTTP 200 without a token and without TLS. It shows about 380 `ray_` series. It is read-only.

### The metrics are not encrypted

With `provider.metrics: true`, Prometheus on the head reads the metrics port of each worker every 15 seconds, over the internet and without TLS.

- Anyone on the network path between a worker and the head can read these metrics: the use of CPU, GPU, memory and disk, and the names of your tasks and actors.
- Anyone on the path, and the host of a worker, can also change them. So a chart can show wrong values, and the charts can stop. Limits on each scrape and on the memory of the two containers protect the Ray head.
- The metrics hold no key and no token.
- Prometheus and Grafana have no login. A person with SSH access to the head and code that runs on the head can read all metrics.
- The two containers can read `/tmp/ray` of the head. This includes the logs of Ray and of your jobs, and the `env_vars` of a `runtime_env`. They cannot read the cluster token, the vast key or the CA key.

### Worker ports are open to the internet

All identity ports of a worker (at most 64) are open on the public IP of the host. TLS and the token protect the services.
A DDoS or a connection flood can stop single workers. It cannot stop the cluster.

### Job credentials go to every worker

`runtime_env` `env_vars` are on every worker that runs the job. Do not use your main credentials. Use a separate IAM user with rights for one S3 prefix only.

### The registry login goes to every host

For a private image, `up` copies the registry login to the head. The provider sends it to vast with each rental, and the host pulls the image with it. So every host that you rent can read the login and the image. This includes a host that never becomes a worker.

- Use a token that can only read. Limit it to the one repository if the registry allows it.
- The head keeps the login in two files with mode 600 until `down`: `/home/ubuntu/ray-vast-<cluster_name>/secrets/image_login` for the provider, and `/root/.docker/config.json`, where Docker saves it.
- The login is not in the environment of Ray on the head or in the settings of the head container.
- ray-vast does not put the login in the environment of the worker container.
- ray-vast does not show the login in its output, its log or the state file.
- Delete the token in the registry when you do not need it any more.

### vast account SSH keys in the container

vast puts the SSH keys of your account into `/root/.ssh/authorized_keys` of every instance. ray-vast does not use SSH on workers. This does not affect an image with no sshd.

### No automatic certificate renewal

Certificates are valid for 365 days. Plan a `down` and an `up` before the CA expires.
Read [Limits](reference/limits.md#certificates-do-not-renew).

## Reporting a problem

Report a problem in the [GitHub issues](https://github.com/duc-ph/ray-vast/issues).
Do not put a key, a token or another secret in an issue.
<!-- TODO: a private contact for vulnerabilities is not decided yet. -->
