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
    more = [{{**check, **plan["check"]}}] if "check" in plan else []
    runs = [{{**check, **plan["workflow"]}}] if "workflow" in plan else []
    print(json.dumps({{"check_runs": [check, *more] if plan["conclusion"] else [], "workflow_runs": runs}}))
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
    (tmp_path / "bin" / "calls").touch()
    dev.CHECK_POLL_S, dev.NO_CHECK_S, dev.CHECKS_LIMIT_S = 0.05, 0.1, 0.1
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
                                  {"conclusion": "success", "other_commit": True},
                                  {"conclusion": "success", "check": {"status": "in_progress", "conclusion": None}},
                                  {"conclusion": "success", "workflow": {"conclusion": "failure"}}],
                         ids=["failed", "cancelled", "missing", "other-commit", "one-pending", "workflow-failed"])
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


@pytest.mark.parametrize(("path", "text", "commit"), [("notes.txt", "work", False), (".env", "KEY=1", False), ("a.py", "# LB" + "06", True)],
                         ids=["not-committed", "ignored", "private-text"])
def test_ship_stops_before_the_push(dev, ship, path, text, commit):
    """Failure: the cleanup deletes the only copy of a file, or a private text becomes public with the push."""
    (Path(git(dev.ROOT, "rev-parse", "--path-format=absolute", "--git-common-dir")) / "info" / "exclude").write_text(".env\n")
    (dev.ROOT / path).write_text(text)
    if commit:
        git(dev.ROOT, "add", ".")
        git(dev.ROOT, "commit", "-q", "-m", "more")
    assert ship(conclusion="success") == (1, [])
    assert (dev.ROOT / path).read_text() == text
    assert git(dev.ROOT, "ls-remote", "--heads", "origin", "change") == ""


def test_ship_does_not_overwrite_a_push_of_someone_else(dev, ship, tmp_path):
    """Failure: the push deletes the commits of another person, also when a fetch has already shown them to git."""
    git(tmp_path, "clone", "-q", "origin.git", "other")
    git(tmp_path / "other", "commit", "-q", "--allow-empty", "-m", "theirs")
    git(tmp_path / "other", "push", "-q", "origin", "HEAD:change")
    git(dev.ROOT, "fetch", "-q", "origin")
    assert ship(conclusion="success") == (1, [])
    assert git(dev.ROOT, "ls-remote", "origin", "change").split()[0] == git(tmp_path / "other", "rev-parse", "HEAD")


def test_ship_keeps_a_worktree_with_files_that_are_not_committed(dev, ship, tmp_path):
    """Failure: the cleanup deletes work that someone wrote while ship waited for the checks."""
    code, merges = ship(conclusion="success", new_file=str(dev.ROOT / "notes.txt"))
    assert (code, len(merges)) == (1, 1)
    assert (dev.ROOT / "notes.txt").read_text() == "work"
    assert git(tmp_path / "main", "branch", "--list", "change")


# --- check and live --------------------------------------------------------------------------------------------------

def test_check_fails_when_the_tests_fail(dev, monkeypatch):
    """Failure: a change with failed tests looks ready to ship."""
    monkeypatch.setattr(dev.subprocess, "run", lambda cmd, **_: subprocess.CompletedProcess(cmd, int("pytest" in cmd)))
    assert dev.main(["check"]) == 1


def test_live_does_not_start_after_a_failed_preflight(dev, monkeypatch):
    """Failure: a run rents machines while the account has leftovers or no credit."""
    started = []
    monkeypatch.setitem(sys.modules, "cluster", type(sys)("cluster"))
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.setattr(dev, "preflight", lambda *_: ["vast credit"])
    monkeypatch.setattr(dev.subprocess, "Popen", lambda *args, **_: started.append(args))
    assert dev.main(["live"]) == 1
    assert started == []


def test_the_slow_and_live_runs_see_a_pytest_of_another_worktree(dev, tmp_path):
    """Failure: two runs at the same time take each other's ports, and a paid run fails."""
    (tmp_path / "wt" / "pytest").write_text("print('ready', flush=True)\nimport time\ntime.sleep(60)\n")
    dev.ROOT = tmp_path / "main"
    assert dev.other_pytest() is None
    other = subprocess.Popen([sys.executable, "pytest"], cwd=tmp_path / "wt", stdout=subprocess.PIPE)
    try:
        other.stdout.readline()
        assert f"(pid {other.pid})" in dev.other_pytest()
        assert dev.main(["slow"]) == 1
    finally:
        other.kill()
        other.communicate()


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
        if self.server.failed_destroys:
            self.server.failed_destroys -= 1
            self.answer({"success": False})
            return
        self.server.destroyed = self.server.destroyed or self.path == "/instances/77/"
        self.answer({"success": True})


@pytest.fixture
def vast():
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), FakeVast)
    server.label, server.destroyed, server.status, server.create_status, server.exit_code, server.late = None, False, "running", 200, None, 0
    server.failed_destroys = 0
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
            f"dev.VAST_API, dev.VAST_POLL_S, dev.LATE_LISTING_S = 'http://127.0.0.1:{vast.server_port}', 0.1, 1; "
            f"sys.exit(dev.main(['vast-run', {str(tmp_path / 'job.sh')!r}, '--machine', '1', *sys.argv[1:]]))")
    started = []

    def vast_run(*options, **setup):
        vars(vast).update(setup)
        started.append(subprocess.Popen([sys.executable, "-c", code, *options], env={**os.environ, "VAST_API_KEY": "k", "TMPDIR": str(tmp_path)},
                                        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, start_new_session=True))
        return started[0]
    yield vast_run
    for proc in started:
        if proc.poll() is None:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait()


@pytest.mark.parametrize(("options", "setup", "code"), [
    ([], {"exit_code": 3}, 3), ([], {"status": "exited"}, 1), ([], {"create_status": 500}, 1), (["--timeout", "0.02"], {"failed_destroys": 2}, 1),
], ids=["script-ends", "container-fails", "create-fails-but-rents", "timeout-and-failed-destroys"])
def test_vast_run_destroys_the_rental_and_reports_the_failure(vast, vast_run, options, setup, code):
    """Failure: a rental runs on and costs money after its script, its container or its create call failed, or the log is lost."""
    proc = vast_run(*options, **setup)
    output, _ = proc.communicate(timeout=30)
    assert (vast.destroyed, proc.returncode) == (True, code), output
    assert "\n-- 0 instance(s)" in output
    assert ("\nhello\n" in output) == ("create_status" not in setup)


@pytest.mark.parametrize("number", [signal.SIGINT, signal.SIGTERM])
def test_vast_run_destroys_the_rental_after_a_stop(vast, vast_run, number):
    """Failure: Ctrl-C or a kill (also with a SIGHUP at the same time, or during the destroy) leaves a rental that costs money."""
    proc = vast_run()
    assert vast.log_requested.wait(20)
    for sent in (signal.SIGSTOP, number, signal.SIGHUP, signal.SIGCONT):  # the two signals arrive together
        proc.send_signal(sent)
    time.sleep(0.05)
    proc.send_signal(number)
    output, _ = proc.communicate(timeout=30)
    assert (vast.destroyed, proc.returncode) == (True, 128 + min(number, signal.SIGHUP)), output
