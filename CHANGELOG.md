# Changelog

## 0.5.1

Security fixes. Update, and make running clusters again with `ray-vast down` and `ray-vast up`.

- The cluster token no longer goes to a worker without encryption. This happened with `ray list runtime-envs` and with the logs of a job whose driver runs on a worker. These connections now use TLS.
- `ray job submit --entrypoint-num-gpus 1` and `ray job logs` for such a job now work. `ray list runtime-envs` now reaches the workers, but a bug in Ray 2.61 can still make it fail.
- `up` checks the SSH host key of the head from the first connection.
- `max_dollars_per_hour` counts the price of the whole disk (`disk_gb`). Before, it counted about 8 GB. Fewer offers can fit your budget.
- One worker IP can no longer block the head server with many connections.
- A host is skipped for 1 hour after two of its workers ended within 10 minutes after they joined.
- `ray-vast dashboard` has `--port`, and stops when the port is in use.
- `up` refuses `provider.vast_api_url`, `port_a` and `port_b`, which are for tests only.
- SSH does not forward your agent to the head, except in `ray-vast attach` if your SSH config asks for it.
- The head container sees only the directories that it needs. The Prometheus and Grafana images are pinned by digest.
- The IAM policy `ray-vast-user` allows only public machine images. Update the policy in your account.

## 0.5.0

- ray-vast is now tested with Ray 2.61, and no longer with Ray 2.59. The example files use the Ray 2.61 image. Install the same Ray on your laptop: `pip install "ray[default]==2.61.*"`.
- `provider.metrics: true` works with Ray 2.61.
- With Ray 2.61 and without `provider.metrics`, the metrics port of a worker needs the cluster token.
- Ray 2.61 needs Python 3.11 or later on your laptop.
- Docs: Ray Data needs only one setting, and only for a node type with `CPU` above 54.

## 0.4.0

- Docs: the job examples use the directory `job`. The old examples used `--working-dir .`, which sends your `.env` with your AWS and vast keys to the vast hosts. If you ran them, replace the keys.
- `provider.image` can be a private image. Set `provider.image_login_env` to the name of the variable that holds the registry login.
- `provider.metrics: true` starts Prometheus and Grafana on the head, so the Ray dashboard shows its time-series charts. It is off by default.
- Workers with Python 3.13 can connect to the head. The cluster certificates now pass the strict checks of Python 3.13. An existing cluster keeps its old certificates. To get new certificates, run `ray-vast down` and then `ray-vast up`.
- `ray-vast dashboard` prints the command that shows the token for the browser.
- `ray-vast up` prints a line before each long step: the boot of the head, the pull and build of the head image, and the start of Ray. The first line says that the head image installs ray-vast.
- `ray-vast down` cleans AWS also when the vast API fails. Then it says that the vast cleanup failed, and it exits with code 1. It also destroys an instance that the head rents while it shuts down.
- `ray-vast down` finishes the vast cleanup also when the AWS cleanup fails. Then it reports the AWS error and exits with code 1.
- `ray-vast down` without a vast key exits with code 1. Before, it exited with code 0.
- The process-limit warning also counts the worker ports of a host without IPv6.
- The container log of a worker shows why the worker cannot reach the head or vast at its start.

## 0.3.0

The first public release.

- Two workers on one public IP reach each other through hairpin NAT. Each worker tests hairpin NAT before it enrolls. An IP without hairpin NAT takes one worker only. The provider logs the IPs that it skips for this reason.
