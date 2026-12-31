# Architecture

The head runs on AWS EC2. The workers are vast.ai containers.
The nodes talk directly over the public internet, across NAT, with TLS and a token. There is no VPN.

```mermaid
flowchart TB
  subgraph laptop["Your laptop"]
    cli["ray-vast CLI"]
    rayjob["ray job submit"]
  end
  subgraph ec2["AWS EC2 head"]
    rayhead["Ray head: GCS, dashboard"]
    autoscaler["Autoscaler + ray-vast provider"]
    server["Head server"]
  end
  subgraph vast["vast.ai hosts"]
    subgraph w1["Worker container"]
      boot1["Bootstrap and watchdog"]
      ray1["Ray worker node"]
    end
    subgraph w2["Worker container"]
      boot2["Bootstrap and watchdog"]
      ray2["Ray worker node"]
    end
  end
  cli -- "SSH" --> ec2
  rayjob -- "SSH tunnel" --> rayhead
  autoscaler -- "rent, destroy (vast API)" --> vast
  boot1 -- "enroll, heartbeat (TLS)" --> server
  boot2 -- "enroll, heartbeat (TLS)" --> server
  ray1 <-- "Ray (TLS + token)" --> rayhead
  ray2 <-- "Ray (TLS + token)" --> rayhead
  ray1 <-- "Ray (TLS + token)" --> ray2
```

## The head

The head is one EC2 instance. Ray runs there in the Docker container `ray-vast-head`, from your image plus the ray-vast package. So Python and Ray are the same on all nodes.

The provider is the part of the autoscaler that rents and destroys vast instances. The head server is the part that the workers contact.
Both keep their state in memory only.

The head declares `CPU: 0`. So tasks and actors with resources run on the workers.

## From demand to worker

1. **Demand.** A task, an actor or a placement group needs resources that no node has. The autoscaler asks the provider for workers of a node type.
2. **Rent.** The provider rents the cheapest offers that match the offer query and fit the budget. An instance that is rented but not yet a worker is a *candidate*. The provider rents more candidates than it needs (`candidate_factor`), because some hosts fail.
3. **Pull.** vast pulls the image and starts the container. A small program, the bootstrap, starts in it.
4. **Checks.** The bootstrap and the head check the host: its network, its isolation from co-tenants, its open ports, its CPU cores and its GPU count.
5. **Enrollment.** The candidate shows a one-time join token to the head. It gets its certificate and the cluster token. The rental request does not contain them, because vast shows the request in the metadata of the instance.
6. **Ray.** The first candidates that enroll become workers and start Ray. The provider destroys the other candidates.

A host that fails goes on the blocklist of the cluster for 1 day, or for 30 days if its isolation, CPU or GPU check failed. `down` clears the blocklist.

A worker can also end by itself within 10 minutes after its enrollment, for example because its container exits. When this happens on the same host for the second time, the host goes on the blocklist for 1 hour. `monitor.log` then says `machine <id> is skipped for 1 hour`. A worker that Ray ends does not count.

If 3 requested workers of a node type in a row do not arrive, the provider stops new rentals of this node type for 10 minutes. So a broken image does not cost money again and again.

## The network

vast maps up to 64 ports of the host to the same ports of the container. Ray advertises the public IP of the host and these ports, so other nodes reach the worker directly.
Ray uses 6 of the ports itself. Each Ray worker process needs one of the others. This limits [the number of processes at once](../libraries/many-tasks.md#the-number-of-processes-at-once).

A container does not own the public IP that Ray advertises. So ray-vast loads a small library (`LD_PRELOAD`) into the Ray processes on all nodes. It translates between the public and the private IP.
Ray's dashboard uses plain HTTP to the agents of each worker, for example to show the log of a job. On the head, the library sends these connections through a TLS relay.

The ports of the head are:

| Port | Use | Who can connect |
|---|---|---|
| 22 | SSH | Your IP and the worker IPs |
| 6379 to 6383, 10001 to 10100 | Ray | The worker IPs |
| 44217, 44227 | Ray metrics | The worker IPs |
| 7443, 7444 | Head server | The worker IPs |
| 8265 | Ray dashboard | Programs on the head. Use `ray-vast dashboard`. |
| 6384, 6385 | Ray agents | Programs on the head |
| 3000, 9090 | Grafana and Prometheus, with `provider.metrics: true` | Programs on the head |

## How a worker ends

After the start of Ray, the bootstrap becomes the watchdog. It sends a heartbeat to the head every 30 seconds.
A worker that loses the head destroys its own instance through the vast API. This needs a working network. Read [When the head dies](#when-the-head-dies).

| Cause | Who destroys the instance |
|---|---|
| The worker is idle for `idle_timeout_minutes` | The autoscaler |
| No heartbeat for 5 minutes | The worker and the provider |
| Ray on the worker stops, for example because the head is gone | The worker |
| A candidate does not enroll within 10 minutes | The candidate |
| The candidate passes the [pull limit](../how-to/node-types.md#image-size-and-the-pull-limit), or does not enroll within 1 minute after its container runs | The provider |
| The public IP changes, or the container restarts | The provider or the worker |
| vast reports an error, or stops listing the instance | The provider |
| The provider does not know an instance with the label of the cluster | The provider |
| `ray-vast down` | The CLI |

The reason is in the [head log](../how-to/troubleshoot.md#where-the-logs-are).

## When the head dies

ray-vast does not restart the head. **Always run `ray-vast down` when the head is lost.** Until then, these can cost money:

- The EC2 instance of the head can stay.
- A worker with a working network destroys itself after 5 minutes without a heartbeat. If its host lost the network, the worker cannot destroy itself, and the vast instance stays. While the head runs, the provider destroys such an instance after 5 minutes. Without the head, only `down` destroys it.

Then run `ray-vast up`. The new cluster starts with no state.
A reboot or a stop of the EC2 instance also ends the cluster.
