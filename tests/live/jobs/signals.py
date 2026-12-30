# Signals to PID 1 of a worker. Each mode prints JSON lines.
#   signals.py signals <node id> <wait>   50 orphans, then SIGKILL, SIGQUIT, SIGUSR1, SIGUSR2, SIGCONT to PID 1; wait (s)
#   signals.py sigterm <node id>          SIGTERM to PID 1 (prints t0 first)
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import ray
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy


def pid1():
    with open("/proc/1/cmdline", "rb") as f:
        cmdline = f.read().replace(b"\0", b" ").decode(errors="replace").strip()
    with open("/proc/1/stat") as f:
        start_ticks = f.read().rsplit(")", 1)[1].split()[19]  # field 22: start time; it changes only if PID 1 restarts
    return {"pid1_cmdline": cmdline, "pid1_start_ticks": int(start_ticks)}


def zombies_of_pid1():
    count = 0
    for pid in filter(str.isdigit, os.listdir("/proc")):
        try:
            with open(f"/proc/{pid}/stat") as f:
                fields = f.read().rsplit(")", 1)[1].split()
        except OSError:
            continue
        if fields[0] == "Z" and fields[1] == "1":
            count += 1
    return count


@ray.remote(num_cpus=1)
def send_signals(wait_s):
    before = pid1()
    # 50 orphans: each `sh` exits at once, so its `sleep` gets a new parent. PID 1 must collect them when they end.
    for _ in range(50):
        subprocess.run(["sh", "-c", "sleep 3 &"], check=True)
    time.sleep(1)
    orphan_parents = {}
    for pid in filter(str.isdigit, os.listdir("/proc")):
        try:
            if Path(f"/proc/{pid}/cmdline").read_bytes() == b"sleep\x003\x00":
                ppid = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[1]
                orphan_parents[ppid] = orphan_parents.get(ppid, 0) + 1
        except OSError:
            continue
    time.sleep(5)
    result = {"orphan_parents": orphan_parents, "zombies_of_pid1_after_orphans": zombies_of_pid1(), "kill": {}}
    for sig in (signal.SIGKILL, signal.SIGQUIT, signal.SIGUSR1, signal.SIGUSR2, signal.SIGCONT):
        try:
            os.kill(1, sig)
            result["kill"][sig.name] = "sent"
        except OSError as e:
            result["kill"][sig.name] = repr(e)
    time.sleep(wait_s)
    after = pid1()
    result.update(pid1_before=before, pid1_after=after, pid1_same=before == after, zombies_of_pid1_end=zombies_of_pid1())
    return result


@ray.remote(num_cpus=1)
def send_sigterm():
    os.kill(1, signal.SIGTERM)
    return {"sigterm": "sent", "utc": time.time()}


ray.init()
mode = sys.argv[1]
on_node = NodeAffinitySchedulingStrategy(sys.argv[2], soft=False)
if mode == "signals":
    print(json.dumps(ray.get(send_signals.options(scheduling_strategy=on_node).remote(float(sys.argv[3])))), flush=True)
elif mode == "sigterm":
    print(json.dumps({"t0": time.time(), "t0_utc": time.strftime("%FT%TZ", time.gmtime())}), flush=True)
    try:
        print(json.dumps(ray.get(send_sigterm.options(scheduling_strategy=on_node).remote(), timeout=60)), flush=True)
    except Exception as e:  # the worker can be gone before the answer comes back
        print(json.dumps({"task_error": type(e).__name__}), flush=True)
else:
    raise SystemExit(f"unknown mode {mode!r}")
