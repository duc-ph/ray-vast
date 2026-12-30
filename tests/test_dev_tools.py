"""scripts/dev: the failures that would cost money, lose work, merge something wrong or publish private text."""
import http.server
import importlib.machinery
import importlib.util
import json
import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

DEV = Path(__file__).resolve().parents[1] / "scripts" / "dev"


@pytest.fixture
def dev(tmp_path, monkeypatch):
    """The script as a module, for a new main checkout `main` with an origin, and a worktree `wt` on the branch `change`."""
    loader = importlib.machinery.SourceFileLoader("dev_script", str(DEV))
    module = importlib.util.module_from_spec(importlib.util.spec_from_loader("dev_script", loader))
    loader.exec_module(module)
    for role in ("AUTHOR", "COMMITTER"):
        monkeypatch.setenv(f"GIT_{role}_NAME", "test")
        monkeypatch.setenv(f"GIT_{role}_EMAIL", "test@example.com")
    git(tmp_path, "init", "-q", "--bare", "-b", "main", "origin.git")
    git(tmp_path, "clone", "-q", "origin.git", "main")
    git(tmp_path / "main", "checkout", "-q", "-B", "main")
    git(tmp_path / "main", "commit", "-q", "--allow-empty", "-m", "first")
    git(tmp_path / "main", "push", "-q", "origin", "main")
    git(tmp_path / "main", "worktree", "add", "-q", "--no-track", "-b", "change", str(tmp_path / "wt"), "origin/main")
    module.ROOT = tmp_path / "wt"
    monkeypatch.chdir(tmp_path)
    return module


def git(cwd, *args):
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


# --- lint-text -------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize(("path", "text"), [
    ("src/a.py", "# proved by C9" + ".2.2"), ("tests/a.py", "# see LB" + "06"), ("a.sh", "# run R" + "01"), ("a.py", "# fact F" + "4"),
    ("a.py", "# spike S" + "6"), ("a.py", "# decision D" + "3"), ("a.py", "# design" + " 5.5"),
    ("README.md", "https://github.com/duc-ph/ray-vast-" + "dev/issues"), ("docs/a.md", "It no" + " longer runs."),
    ("README.md", "Previously" + " it ran."), ("docs/a.md", "One \u2014 two."),
])
def test_lint_text_finds_each_kind_of_private_text(dev, capsys, path, text):
    """Failure: a pattern that matches nothing lets private text into the public repository."""
    (dev.ROOT / path).parent.mkdir(exist_ok=True)
    (dev.ROOT / path).write_text(f"S3 is a service.\n{text}\n")
    git(dev.ROOT, "add", ".")
    assert dev.main(["lint-text"]) == 1
    assert capsys.readouterr().out.startswith(f"{path}:2: ")


# --- ship ------------------------------------------------------------------------------------------------------------

FAKE_GH = """#!{python}
import json, pathlib, subprocess, sys
here, args = pathlib.Path(__file__).parent, sys.argv[1:]
with open(here / "calls", "a") as f:
    f.write(" ".join(args) + "\\n")
plan = json.loads((here / "plan.json").read_text())
if args[:2] == ["pr", "list"]:
    print("[]")
elif args[:2] == ["pr", "create"]:
    print("https://example.com/pull/1")
elif args[0] == "api":
    sha = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    check = {{"name": "fast", "status": "completed", "html_url": "https://example.com/job/1", "conclusion": plan["conclusion"],
             "head_sha": "0" * 40 if plan.get("other_commit") else sha}}
    print(json.dumps({{"check_runs": [check] if plan["conclusion"] else [], "workflow_runs": []}}))
elif args[:2] == ["pr", "merge"]:
    if "new_file" in plan:
        pathlib.Path(plan["new_file"]).write_text("work")
elif args[:2] == ["pr", "view"]:
    print(json.dumps({{"state": "MERGED", "mergeCommit": {{"oid": "abc"}}}}))
"""


@pytest.fixture
def ship(dev, tmp_path, monkeypatch):
    """`ship(**plan)` commits a change in the worktree and ships it with a fake gh. Returns (exit code, the merge calls)."""
    (tmp_path / "bin").mkdir()
    (tmp_path / "bin" / "gh").write_text(FAKE_GH.format(python=sys.executable))
    (tmp_path / "bin" / "gh").chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path / 'bin'}:{os.environ['PATH']}")
    dev.CHECK_POLL_S, dev.NO_CHECK_S = 0.05, 0.1
    (tmp_path / "body.md").write_text("body")
    (dev.ROOT / "change.txt").write_text("change")
    git(dev.ROOT, "add", ".")
    git(dev.ROOT, "commit", "-q", "-m", "change")

    def ship(**plan):
        (tmp_path / "bin" / "plan.json").write_text(json.dumps(plan))
        code = dev.main(["ship", "--title", "Change", "--body-file", str(tmp_path / "body.md")])
        calls = (tmp_path / "bin" / "calls").read_text().splitlines()
        return code, [c for c in calls if c.startswith("pr merge")]
    return ship


@pytest.mark.parametrize("plan", [{"conclusion": "failure"}, {"conclusion": "cancelled"}, {"conclusion": None},
                                  {"conclusion": "success", "other_commit": True}], ids=["failed", "cancelled", "missing", "other-commit"])
def test_ship_does_not_merge_without_passed_checks_of_this_commit(dev, ship, capsys, plan):
    """Failure: ship merges a commit that no check has passed."""
    assert ship(**plan) == (1, [])
    assert dev.ROOT.exists()
    if plan["conclusion"] in ("failure", "cancelled"):
        assert "fast: " + plan["conclusion"] + " https://example.com/job/1" in capsys.readouterr().err


def test_ship_merges_the_checked_commit_and_removes_only_what_is_merged(dev, ship, tmp_path):
    """Failure: ship merges a later commit than the checked one, or says that it is done and leaves the branch behind."""
    sha = git(dev.ROOT, "rev-parse", "HEAD")
    assert ship(conclusion="success") == (0, [f"pr merge https://example.com/pull/1 --squash --match-head-commit {sha}"])
    assert not dev.ROOT.exists()
    assert git(tmp_path / "main", "branch", "--list", "change") == ""
    assert git(tmp_path / "main", "ls-remote", "--heads", "origin", "change") == ""


def test_ship_keeps_a_worktree_with_files_that_are_not_committed(dev, ship, tmp_path):
    """Failure: the cleanup deletes work that someone wrote while ship waited for the checks."""
    code, merges = ship(conclusion="success", new_file=str(dev.ROOT / "notes.txt"))
    assert (code, len(merges)) == (1, 1)
    assert (dev.ROOT / "notes.txt").read_text() == "work"
    assert git(tmp_path / "main", "branch", "--list", "change")


# --- vast-run --------------------------------------------------------------------------------------------------------

class FakeVast(http.server.BaseHTTPRequestHandler):
    """One offer and one rental. `create_status` 500: vast rents, but the answer is an error and the list shows it late."""
    def log_message(self, *args):
        pass

    def answer(self, body, status=200):
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        self.rfile.read(int(self.headers["Content-Length"]))
        self.answer({"offers": [{"id": 5, "machine_id": 1, "num_gpus": 1, "gpu_name": "GPU", "dph_total": 0.1}]})

    def do_PUT(self):
        vast, body = self.server, json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path.startswith("/asks/"):
            vast.label, vast.late = body["label"], 2 if vast.create_status == 500 else 0
            self.answer({"success": True, "new_contract": 77}, vast.create_status)
        else:
            vast.log_requested.set()
            self.answer({"result_url": f"http://127.0.0.1:{vast.server_port}/log"})

    def do_GET(self):
        vast = self.server
        if self.path == "/log":
            self.answer(b"hello\n" + (f"\n{vast.label} exit code {vast.exit_code}\n".encode() if vast.exit_code is not None else b""))
            return
        vast.late -= 1
        rented = vast.label and not vast.destroyed and vast.late < 0
        self.answer({"instances": [{"id": 77, "label": vast.label, "actual_status": vast.status}] if rented else []})

    def do_DELETE(self):
        self.server.destroyed = self.server.destroyed or self.path == "/instances/77/"
        self.answer({"success": True})


@pytest.fixture
def vast():
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), FakeVast)
    server.label, server.destroyed, server.status, server.create_status, server.exit_code, server.late = None, False, "running", 200, None, 0
    server.log_requested = threading.Event()
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield server
    server.shutdown()
    server.server_close()


@pytest.fixture
def vast_run(vast, tmp_path):
    """`vast_run(**setup)` starts `dev vast-run` as a process (a real signal must reach it), against the fake vast API."""
    (tmp_path / "job.sh").write_text("echo hello\n")
    code = (f"import importlib.machinery as m, sys; dev = m.SourceFileLoader('dev_script', {str(DEV)!r}).load_module(); "
            f"dev.VAST_API, dev.VAST_POLL_S = 'http://127.0.0.1:{vast.server_port}', 0.1; "
            f"sys.exit(dev.main(['vast-run', {str(tmp_path / 'job.sh')!r}, '--machine', '1']))")
    started = []

    def vast_run(**setup):
        vars(vast).update(setup)
        started.append(subprocess.Popen([sys.executable, "-c", code], env={**os.environ, "VAST_API_KEY": "k", "TMPDIR": str(tmp_path)},
                                        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, start_new_session=True))
        return started[0]
    yield vast_run
    for proc in started:
        if proc.poll() is None:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait()


@pytest.mark.parametrize(("setup", "code"), [({"exit_code": 3}, 3), ({"status": "exited"}, 1), ({"create_status": 500}, 1)],
                         ids=["script-ends", "container-fails", "create-fails-but-rents"])
def test_vast_run_destroys_the_rental_and_reports_the_failure(vast, vast_run, setup, code):
    """Failure: a rental runs on and costs money after its script, its container or its create call failed."""
    proc = vast_run(**setup)
    output, _ = proc.communicate(timeout=30)
    assert (vast.destroyed, proc.returncode) == (True, code), output
    assert "\n-- 0 instance(s)" in output


@pytest.mark.parametrize("number", [signal.SIGINT, signal.SIGTERM])
def test_vast_run_destroys_the_rental_after_a_stop(vast, vast_run, number):
    """Failure: Ctrl-C or a kill (also a second one, during the destroy) leaves a rental that costs money."""
    proc = vast_run()
    assert vast.log_requested.wait(20)
    proc.send_signal(number)
    time.sleep(0.05)
    proc.send_signal(number)
    output, _ = proc.communicate(timeout=30)
    assert (vast.destroyed, proc.returncode) == (True, 128 + number), output
