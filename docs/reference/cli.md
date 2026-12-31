# CLI

```text
ray-vast {up,down,attach,dashboard} CLUSTER_YAML
```

| Command | What it does |
|---|---|
| `up` | Makes the head on AWS and starts Ray on it. |
| `down` | Removes everything of the cluster, on AWS and on vast. |
| `attach` | Opens an SSH shell on the head. |
| `dashboard` | Opens an SSH tunnel to the Ray dashboard. |

| Exit code | Meaning |
|---|---|
| 0 | Success. |
| 1 | An error. For `down`: something is left, or `down` could not check vast or AWS. |
| 2 | A bad command line. |

`attach` and `dashboard` return the exit code of `ssh`.

## `ray-vast up`

```bash
ray-vast up cluster.yaml
```

`up` checks the YAML and stops at the first error. It stops also if the cluster already exists.
Then it makes the [AWS resources](iam.md#what-up-makes-in-aws), builds the head image and starts Ray. The pull and build of the head image have a limit of 30 minutes.

`up` rents no vast instance itself. Workers start when a job needs them, or for `min_workers`.

If `up` fails, the head can exist already and cost money. Run `ray-vast down`. Read [`up` fails](../how-to/troubleshoot.md#up-fails).

The head installs from PyPI the same ray-vast version as your laptop. For development, `--wheel FILE` installs a wheel file instead. From a git clone, `up` builds and installs a wheel of the source tree.

## `ray-vast down`

```bash
ray-vast down cluster.yaml
```

`down` terminates the head, destroys every vast instance with the label `ray-vast:<cluster_name>`, and deletes the AWS resources and the local state files.

The output has the line `left: nothing` when all is gone. If something is left or not checked, `down` lists it and exits with code 1. Read [Clean up after a failure](../how-to/clean-up.md).

If `down` cannot terminate the head, it says that nothing was cleaned up and stops. The head and the vast instances can still run and cost money. Correct the AWS error and run `down` again.

## `ray-vast attach`

```bash
ray-vast attach cluster.yaml
```

`attach` opens a shell on the EC2 instance, as the user `ubuntu`. Ray runs in the Docker container `ray-vast-head`. Run Ray commands in it:

```bash
sudo docker exec ray-vast-head ray status
```

`attach` uses the agent forwarding and X11 forwarding settings of your SSH config. The other commands turn both off.

## `ray-vast dashboard`

```bash
ray-vast dashboard cluster.yaml
```

`dashboard` saves the cluster token to `~/.ray-vast/<cluster_name>/token` and prints the `export` line that `ray job submit` needs.
Then it opens the tunnel to http://127.0.0.1:8265. The browser asks for the token. Ctrl-C closes the tunnel.

`-p PORT` or `--port PORT` uses another port on your laptop. `dashboard` stops with an error if the port is in use.

With `provider.metrics: true`, the tunnel also uses port 3000 on your laptop, for the charts.

## State files

ray-vast keeps these files on your laptop, in `~/.ray-vast/`. `down` deletes them.

| File | Content |
|---|---|
| `<cluster_name>.json` | The region, and the IDs of the AWS resources. |
| `<cluster_name>/ssh_key.pem` | The private SSH key of the head. `attach` and `dashboard` need it, so run them on the machine that ran `up`. |
| `<cluster_name>.known_hosts` | The SSH host key of the head. `up` makes it, and `attach` and `dashboard` accept no other key. |
| `<cluster_name>/token` | The cluster token. |

## Environment variables and `.env`

Each command reads the file `.env` in the current directory. The environment has priority over `.env`.

| Variable | Use |
|---|---|
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | The access key of your AWS user. |
| `AWS_PROFILE` | An AWS profile, if you do not set the AWS keys. Without both, ray-vast uses the default AWS credentials. |
| `VAST_API_KEY` | The vast API key. If it is not set, ray-vast reads `~/.config/vastai/vast_api_key`. |
| The name in `provider.image_login_env` | The registry login of a [private image](../how-to/node-types.md#use-a-private-image). Only `up` reads it. |
