# Contributing to ray-vast

## Set up

Work on a Linux box with Docker, git, [uv](https://docs.astral.sh/uv/) and the [GitHub CLI](https://cli.github.com/) (`gh`).
`scripts/dev` has one command for each step of a change. It works on the worktree that holds the script, from any directory.
A command exits with 0 only when all of its work is done. `scripts/dev <command> --help` shows the options.

```
scripts/dev worktree my-change    # a branch from origin/main (or from --base), its own worktree and its own .venv
```

Without a worktree, run `uv venv` and `uv pip install -e '.[test]'` in your clone. `scripts/dev` uses the `.venv` directory.
The `test` extra in `pyproject.toml` has the only version pins of ruff and mkdocs-material.

## Make a change

```
scripts/dev check                            # ruff, the text check, the docs build, the fast tests
scripts/dev check tests/test_provider.py     # the same, with only these tests
scripts/dev slow                             # once, before you finish
scripts/dev ship --title "..." --body-file body.md
```

- `check` needs no Docker, no AWS key and no vast key.
- `lint-text` (a part of `check`) finds internal test IDs, links to private repositories, and em dashes and history words in the docs.
- `ship` rebases on `origin/main`, runs `lint-text`, pushes, opens the pull request, and waits for the checks of this commit. Then it merges with squash, and removes the branch and its worktree. It refuses to start when the worktree has uncommitted files, or ignored files such as `.env` or `test-results/`: move them first. Without merge rights, use `ship --no-merge`. It needs push rights on this repository. From a fork, push and open the pull request with `gh`.

GitHub Actions (`.github/workflows/tests.yml`) runs `ruff`, `docs`, `text` and these tests on each pull request:

- The fast tests on Python 3.10 to 3.13 with the newest Ray for that Python version, and on Python 3.11 with Ray 2.59.
- The slow worker tests (`tests/test_worker_bootstrap.py`).

The checks use no secrets. They do not run the other slow tests or the live tests.

## Tests

| Marker | Meaning | Command |
|---|---|---|
| (none) | Fast. No container and no long wait. About 1 minute. | `scripts/dev check` |
| `slow` | Containers, a local Ray cluster or real timers. It needs Docker. About 10 minutes. No cost. | `scripts/dev slow` |
| `live` | Real AWS or vast.ai (`tests/live/`). It can cost money. | `scripts/dev live` |

### Rules

- Each test names a failure that no other test catches. Do not write a test that repeats a setting.
- Test the behavior at a public interface. Use fakes only for vast, AWS, the clock and randomness.
- Name a test file for the part that it tests, for example `tests/test_provider.py`.

### Rules for slow tests

- `scripts/dev slow` and `scripts/dev live` do not start while another pytest of this repository runs. The runs take each other's ports.
- A test that runs longer than 300 s fails (`pytest-timeout`). A test that needs more time sets its own `@pytest.mark.timeout`.
- Start each process in a new session. Kill the whole process group in a finalizer. A session check fails the run if a process or a container is left.
- Container names start with `<family>-<pid>-`. Put a new family into `FAMILIES` in `tests/fakes/containers.py`. Each run removes its own containers and those of dead runs, never those of a live run.
- The bootstrap tests set `RAYVAST_DIR` to a temporary directory.

### Live tests

The live tests prove the claims of the docs. The docstring of each module in `tests/live/` gives the time and the cost. You need:

- An AWS profile with admin rights (`RAYVAST_LIVE_PROFILE`, default `default`).
- A vast.ai API key (`VAST_API_KEY` or `~/.config/vastai/vast_api_key`).

```
scripts/dev live                                        # all cluster tests, 5 clusters at a time
scripts/dev live tests/live/test_cluster_on_aws.py      # AWS only, no vast rental
scripts/dev live --keep-cluster tests/live/<file>       # to debug: the next run uses the same clusters
```

- First, a free preflight looks for another pytest, old resources, the vast credit, the EC2 quota and a package that builds. A failed check stops the command.
- The run prints one line when a test starts, and one line with its result when it ends.
- Stop a run with Ctrl-C one time, and wait. The clusters end first. Do not stop a parallel `pytest -m live` run directly: pytest-xdist kills its processes before the clusters end.
- The run also stops when the vast credit is below `--min-credit`. `--force` does not lift this limit.
- Each test writes its record to `test-results/<UTC date>/<test name>/`. `--results-dir` changes the root.
- Do the final run without `--keep-cluster`. That run ends the kept clusters.
- Kept clusters of an earlier day fail the preflight. Then use `--force`.
- Give `tests/live` or a file in it. A few `live` tests check single API calls outside a cluster: `pytest -m live tests --ignore tests/live`.
- The private image test runs only with `RAYVAST_LIVE_PRIVATE_IMAGE=<image>` and `RAYVAST_LIVE_IMAGE_LOGIN="-u <user> -p <token> <registry>"`.

To try one script on one rented machine:

```
scripts/dev vast-run probe.py --query '{"gpu_name": {"eq": "RTX 4090"}, "num_gpus": {"eq": 1}}' --max-price 0.5
```

It prints the whole log at the end and exits with the exit code of the script. It destroys the rental after an error, Ctrl-C and SIGTERM. It cannot do so after SIGKILL or a power loss: then destroy the instance with the label `ray-vast-test-<date>-run-<random>` yourself. Put no secret in the script, because vast stores the command. Do not use it during `scripts/dev live`: the end of a live run destroys all instances with the test label of the day.

### Before a release

A maintainer does these steps. Do steps 1 to 3 on the same commit.

1. Run `scripts/dev slow`.
2. Set the two private image variables. Run `scripts/dev live`, and `pytest -m live tests --ignore tests/live`.
3. Upload the release to PyPI.
4. Run the release check: `RAYVAST_LIVE_RELEASE=<version> scripts/dev live tests/live/test_release.py`. It runs the getting-started tutorial with ray-vast from PyPI.

### Secrets

- Never write a secret in a test, a record or a log: the vast key, `CONTAINER_API_KEY`, the cluster token, the join tokens, a registry login, AWS keys or private keys.
- The live tests scan their own records for secrets at the end of each cluster and of the run. A hit fails the run.
- Test data uses documentation addresses (`192.0.2.0/24`, `198.51.100.0/24`, `203.0.113.0/24`), never a real host's address.

## Docs

The user docs are a MkDocs Material site. The source is in `docs/`. The configuration is in `mkdocs.yml`.

`scripts/dev check` builds the site with `--strict`.

Preview the site at http://127.0.0.1:8000:

```
mkdocs serve
```

Do not commit the `site/` directory.
A GitHub Actions workflow (`.github/workflows/docs.yml`) builds the site and publishes it to GitHub Pages on each push to `main` that changes the docs.

Write the docs in ASD-STE100: short sentences, active voice, one idea per sentence.
Every command and field in the docs must match the code (`src/ray_vast/cli.py`, `src/ray_vast/config.py`).
Use placeholders such as `<instance id>` and `<head ip>`, never real instance IDs, IPs or keys.

The `docs/` directory and `mkdocs.yml` are not in the sdist or the wheel.
