# CLI

```text
ray-vast {up,down,attach,dashboard} CLUSTER_YAML [options]
```

Every command takes the path of the cluster YAML. The YAML needs `cluster_name` and `node_config.region` of the head node type.
`down`, `attach` and `dashboard` take the region from the state file `~/.ray-vast/<cluster_name>.json` when it exists.
`ray-vast --help` and `ray-vast <command> --help` show the options.

## Commands

| Command | What it does |
|---|---|
| `up` | Makes the IAM role, the SSH key pair, the 5 security groups, the instance profile and the EC2 head. Builds a derived image on the head. Starts Ray. |
| `down` | Removes everything of the cluster. Prints `left: nothing` when done. |
| `attach` | Opens an SSH shell on the head (user `ubuntu`). |
| `dashboard` | Copies the cluster token to the laptop, prints the `export` line, and opens an SSH tunnel to port 8265 of the head, and with `provider.metrics: true` also to port 3000. |

## Options

| Option | Commands | Meaning |
|---|---|---|
| `--wheel FILE` | `up` | For development. Install this ray-vast wheel on the head. |

## Exit codes

| Code | Meaning |
|---|---|
| 0 | Success. |
| 1 | An error. For `down`: something is left, or `down` could not check vast or AWS. |
| 2 | A bad command line, for example an unknown option. |

`attach` and `dashboard` return the exit code of `ssh`.

## Errors

- A user error prints one line on stderr: `ray-vast <command>: <message>`. The exit code is 1.
- User errors include a missing YAML file, bad YAML syntax, a bad YAML field value, an unknown `AWS_PROFILE` and missing AWS credentials. The message names the file, the field or the profile.
- An AWS error adds more lines: a hint about missing permissions, and for `up`, the `ray-vast down` command.
- `down` prints an AWS error on stderr after the result.
- An unexpected error (a bug) prints a Python traceback. The last line of the traceback has the message.

## `ray-vast up`

```bash
ray-vast up cluster.yaml
```

`up` does these steps:

1. It reads and checks the YAML. For a private image, it reads the registry login. It shows the warnings. It stops at once if the cluster already exists: an EC2 head with the cluster tag, or `~/.ray-vast/<cluster_name>.json`.
2. It checks that the region has a default VPC. It creates the IAM policy `ray-vast-head-boundary` if it is missing (one time in each account). Then it makes the IAM role `ray-vast-<cluster_name>` with this policy as the permissions boundary. If the region has no default VPC, or the policy is missing and your user cannot create it, `up` stops here and makes nothing. Read [The boundary policy](iam.md#the-boundary-policy).
3. It writes `~/.ray-vast/<cluster_name>.json` with the region.
4. It makes the EC2 key pair `ray-vast-<cluster_name>` and saves the private key in `~/.ray-vast/<cluster_name>/ssh_key.pem` (mode 600).
5. It makes the 5 security groups `ray-vast-<cluster_name>-0` … `-4`, the role policy and the instance profile. Group 0 gets one SSH rule for the public IP of your laptop.
6. It starts the EC2 head: Ubuntu 24.04, the `instance_type` of the head node type, 60 GB gp3 disk, IMDSv2 required, no Elastic IP. User data installs Docker.
7. For a private image, it logs in to the registry on the head.
8. With `provider.metrics: true`, it pulls the Prometheus and Grafana images.
9. It builds a derived image on the head: `provider.image` plus ray-vast. Read [Where the head gets ray-vast](#where-the-head-gets-ray-vast). It reads the Ray version of the image, and warns if it is not 2.59.
10. It measures the image size. The size sets the pull limit of the workers.
11. It copies the vast key to the head, and the registry login of a private image. It makes the CA, the cluster token and the head certificate on the head. The CA key never leaves the head.
12. It starts the head container `ray-vast-head` and waits until `ray status` answers.
13. With `provider.metrics: true`, it starts the containers `ray-vast-prometheus` and `ray-vast-grafana`. It does not wait until Grafana answers.

Output:

```text
the head image will install ray-vast==<version> from PyPI
head instance <instance id> starting
head IP <head ip>
waiting for the head to boot
pulling <provider.image> and building the head image (a large image can take many minutes; the limit is 30 minutes)
starting Ray on the head
cluster <cluster_name> is up. Head IP <head ip>.
  dashboard: ray-vast dashboard cluster.yaml   (then open http://127.0.0.1:8265)
  shell:     ray-vast attach cluster.yaml
```

`up` prints a line before each long step: the boot of the head, the pull and build of the head image, and the start of Ray. The pull and the build of the head image have a limit of 30 minutes.

With `provider.metrics: true`, `up` prints two more lines:

- `pulling Prometheus and Grafana`, before the `pulling <provider.image>` line. If this pull fails, `up` stops before it starts Ray. The head exists then. Run `ray-vast down`.
- `charts:    in the dashboard, about a minute from now`, after the `dashboard:` line. Grafana needs this time to start.

`up` adds lines that start with `warning:` when they apply. They come in this order:

1. After the `the head image will install` line: the warnings of the YAML checks (`CPU` above 54).
2. After the `pulling <provider.image>` line: an untested Ray version in the image.

Rules:

- `up` reads the vast key from the first of these: the `VAST_API_KEY` environment variable, then `VAST_API_KEY` in `.env` in the current directory, then `~/.config/vastai/vast_api_key`. It sends the key to the head. The key is never in the YAML.
- For a private image, `up` reads the registry login from the variable that `provider.image_login_env` names. If the variable is not usable, `up` stops before it makes anything. Read [Use a private image](../how-to/node-types.md#use-a-private-image).
- `attach` and `dashboard` use the SSH key that `up` made. So run them on the machine that ran `up`.
- `up` makes no vast rental. Workers start when a job needs them, or for `min_workers`.
- After an AWS error, `up` prints `Run ray-vast down CLUSTER_YAML to remove what was created.`

### Where the head gets ray-vast

`up` installs ray-vast in the derived image. The first line of the `up` output tells the source. `up` uses the first source that applies:

| Source | When | Output line |
|---|---|---|
| A wheel file | You pass `--wheel FILE`. | `the head image will install ray-vast from the wheel FILE` |
| The source tree | `ray-vast` runs from a git clone (an editable install). `up` builds the wheel with `python -m build`. This needs the `build` package (in the `test` extra). | `the head image will install ray-vast from a wheel built from the source tree <path>` |
| PyPI | All other cases: the normal `pip install ray-vast`. | `the head image will install ray-vast==<version> from PyPI` |

- `<version>` is the version of the `ray-vast` package on your laptop. So the head runs the same version as the CLI.
- If the image build fails, `up` stops with `the head image build failed while installing ray-vast==<version> from PyPI; see the build output below`. The end of the build output follows. The head exists then. Run `ray-vast down`.

To test a release on TestPyPI, download its wheel and pass it with `--wheel`:

```bash
pip download --no-deps --index-url https://test.pypi.org/simple/ ray-vast==<version> -d /tmp/rv
ray-vast up cluster.yaml --wheel /tmp/rv/ray_vast-<version>-py3-none-any.whl
```

## `ray-vast down`

```bash
ray-vast down cluster.yaml
```

`down` does these steps:

1. It terminates the EC2 head.
2. It destroys every vast instance with the label `ray-vast:<cluster_name>`. It lists again until none is left, at most 60 times.
3. It waits until the head is terminated. Then it deletes the 5 security groups, the key pair, the instance profile and the role.
4. It deletes the state files in `~/.ray-vast/`, with the private SSH key.
5. It does step 2 again, because the head can rent an instance while it shuts down.
6. It prints what is left.

Output:

```text
terminating head <instance id>
asked vast to destroy 2 instance(s)
deleted security group <group id>
...
deleted key pair ray-vast-<cluster_name>
deleted instance profile ray-vast-<cluster_name>
deleted role ray-vast-<cluster_name>
left: nothing
```

Rules:

- `down` needs no SSH key.
- `down` finds everything by tag, name and label. It works after a failed `up`, when the head is gone, and when the state file is missing.
- If something is left, `down` lists it and exits with code 1. Run `down` again.
- If the vast API fails, `down` still cleans AWS. If the last check of vast fails too, `down` prints `left: vast instances (not checked)`.
- If vast instances are left or not checked, `down` prints `vast cleanup failed` with the reason. Check the vast key, and run `down` again.
- If the AWS cleanup fails after the head was told to terminate, `down` still destroys the vast instances. It prints `left: AWS resources (not checked)` and `AWS cleanup failed`, and keeps the state files. Run `down` again.
- If `down` cannot terminate the head, it says that nothing was cleaned up, and stops with the AWS error. It does not destroy the vast instances, because the head would rent new ones.
- Without a vast key, `down` cleans AWS, warns that the vast instances were not swept, and exits with code 1. Read [Clean up after a failure](../how-to/clean-up.md).

## `ray-vast attach`

```bash
ray-vast attach cluster.yaml
```

`attach` opens an SSH shell on the EC2 host of the head, as the user `ubuntu`. Ray runs in the Docker container `ray-vast-head`. Run Ray commands in it:

```bash
sudo docker exec ray-vast-head ray status
```

## `ray-vast dashboard`

```bash
ray-vast dashboard cluster.yaml
```

1. It copies the cluster token to `~/.ray-vast/<cluster_name>/token` (mode 600).
2. It prints the `export` line for the Ray CLI, and the command that shows the token. The browser asks for this token. `dashboard` does not print the token.
3. It opens an SSH tunnel from port 8265 on your laptop to port 8265 on the head. Ctrl-C closes it. Then the command prints `tunnel closed` and exits with code 0.

If the YAML has `provider.metrics: true`, the tunnel also forwards port 3000 on your laptop to Grafana on the head. The browser loads the charts of the dashboard from there.
If another program uses port 3000 on your laptop, `ssh` prints `bind [127.0.0.1]:3000: Address already in use`. The dashboard and `ray job submit` work, but the charts do not show. Stop the other program, and run `ray-vast dashboard` again.

Output:

```text
for `ray job submit` set:
  export RAY_AUTH_MODE=token RAY_AUTH_TOKEN_PATH=/home/you/.ray-vast/<cluster_name>/token
dashboard at http://127.0.0.1:8265 (Ctrl-C to close the tunnel); use --address http://127.0.0.1:8265
the browser asks for a token; get it with: cat /home/you/.ray-vast/<cluster_name>/token
```

## State files

ray-vast keeps these files on your laptop, in `~/.ray-vast/`:

| File | Content |
|---|---|
| `<cluster_name>.json` | Region, head instance ID and IP, security groups, role and instance profile names. `up` writes it. |
| `<cluster_name>/ssh_key.pem` | The private SSH key of the head. `up` writes it. Mode 600. |
| `<cluster_name>.known_hosts` | SSH host keys of the head (`StrictHostKeyChecking=accept-new`). |
| `<cluster_name>/token` | The cluster token. `dashboard` writes it. Mode 600. |

`down` deletes all of them.

## Cluster names

The cluster name must match `[A-Za-z0-9][A-Za-z0-9_-]{0,39}`. It has 1 to 40 characters: letters, digits, `_` and `-`. It starts with a letter or digit.

## Environment variables and `.env`

Each command reads the file `.env` in the current directory. A line `NAME=value` sets the variable `NAME`, if the environment does not set it already.

| Variable | Use |
|---|---|
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | The access key of your AWS user. |
| `VAST_API_KEY` | The vast API key. If it is not set, ray-vast reads `~/.config/vastai/vast_api_key`. |
| The name in `provider.image_login_env` | The registry login of a private image: `-u <user> -p <token> <registry>`. Only `up` reads it. |
| `AWS_PROFILE` | An AWS profile, if you do not put the AWS keys in `.env`. Without the keys and without `AWS_PROFILE`, ray-vast uses the default AWS credentials. |

## Ray commands that do not work

Some `ray` cluster commands do not work with this provider. The list is in [Limits](limits.md#some-ray-commands-do-not-work).
