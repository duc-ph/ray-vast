# Looks for a secret in the environment of every process of one worker container, PID 1 and the Ray processes included.
# The job gets only the length and the SHA-256 of the secret, so that the secret itself is not in the job.
# Usage: python find_in_environ.py <length> <sha256>
# PASS: no environment holds the secret, and the task could read the environment of PID 1 and of the raylet.
import sys

import ray

from jobcommon import error_info, result, start

ID = "find_in_environ"
start(ID, 2400)


@ray.remote(num_cpus=1)
def look(length, digest):
    import glob
    import hashlib
    import os
    read, holders = [], []
    for path in glob.glob("/proc/[0-9]*/environ"):
        try:
            with open(path, "rb") as f:
                data = f.read()
            with open(path.replace("environ", "comm")) as f:
                name = f.read().strip()
        except OSError:  # a process that ended, or one of another user
            continue
        pid = path.split("/")[2]
        read.append("pid 1" if pid == "1" else name)
        if any(hashlib.sha256(data[i:i + length]).hexdigest() == digest for i in range(len(data) - length + 1)):
            holders.append(f"{name} ({pid})")
    return {"container_id": os.environ.get("CONTAINER_ID"), "read": sorted(set(read)), "holders": holders}


try:
    data = ray.get(look.remote(int(sys.argv[1]), sys.argv[2]))
except Exception as e:
    result(ID, "FAIL", error_info(e))
result(ID, "PASS" if not data["holders"] and {"pid 1", "raylet"} <= set(data["read"]) else "FAIL", data)
