# Process-limit job, Ray Data: range -> map_batches (num_cpus=0.05) -> groupby(key).count(), with more tasks than worker
# ports. The tasks wait for a free process, and the job completes without a setting.
# Usage: python pair_data.py many
import time

import numpy as np
import ray

from paircommon import PROGRESS, SCALE, error_info, finish, start

ID = "pair_data"
mode = start(ID, 900)
BLOCKS = max(20, int(400 * SCALE))
ROWS = max(20, int(400 * SCALE)) * 1000


def add_key(batch):
    time.sleep(0.05)
    batch["key"] = batch["id"] % 16
    return batch


params = {"blocks": BLOCKS, "rows": ROWS}
print(f"JOB_PARAMS {params}", flush=True)
PROGRESS.update(params, stage="groupby")
try:
    t = time.time()
    ds = ray.data.range(ROWS, override_num_blocks=BLOCKS)
    ds = ds.map_batches(add_key, num_cpus=0.05)
    groups = ds.groupby("key").count().take_all()
    seconds = time.time() - t
except Exception as e:
    finish(ID, mode, "ERROR", dict(error_info(e), progress=dict(PROGRESS)))
total = int(np.sum([g["count()"] for g in groups]))
kind = "COMPLETED" if total == ROWS and len(groups) == 16 else "ERROR"
finish(ID, mode, kind, dict(params, groups=len(groups), total=total, seconds=round(seconds, 1)))
