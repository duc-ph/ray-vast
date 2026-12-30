# Process-limit pair, Ray Data: a pipeline: range -> map_batches -> groupby(key).count().
#   many:  Ray Data defaults, and maps with num_cpus=0.05: more tasks than worker ports. The tasks wait for a free process, and
#          the job completes.
#   tuned: the setting of docs/libraries/data.md: resource_limits CPU = the processes at once. All tasks take 1 CPU.
# Usage: python pair_data.py many|tuned
import time

import numpy as np
import ray
from ray.data import DataContext, ExecutionResources

from paircommon import PROGRESS, SCALE, error_info, finish, start, target

ID = "pair_data"
mode = start(ID, 900)
cpus, ports, budget = target()
BLOCKS = max(20, int(400 * SCALE))
ROWS = max(20, int(400 * SCALE)) * 1000


def add_key(batch):
    time.sleep(0.05)
    batch["key"] = batch["id"] % 16
    return batch


params = {"blocks": BLOCKS, "rows": ROWS}
tuned = mode == "tuned"
if tuned:
    DataContext.get_current().execution_options.resource_limits = ExecutionResources(cpu=budget)
    params["resource_limits_cpu"] = budget
print(f"JOB_PARAMS {params}", flush=True)
PROGRESS.update(params, stage="groupby")
try:
    t = time.time()
    ds = ray.data.range(ROWS, override_num_blocks=BLOCKS)
    ds = ds.map_batches(add_key, **({} if tuned else {"num_cpus": 0.05}))
    groups = ds.groupby("key").count().take_all()
    seconds = time.time() - t
except Exception as e:
    finish(ID, mode, "ERROR", dict(error_info(e), progress=dict(PROGRESS)))
total = int(np.sum([g["count()"] for g in groups]))
kind = "COMPLETED" if total == ROWS and len(groups) == 16 else "ERROR"
finish(ID, mode, kind, dict(params, groups=len(groups), total=total, seconds=round(seconds, 1)))
