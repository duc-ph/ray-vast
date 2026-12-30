# Process-limit pair, Ray Train (PyTorch, gloo, CPU) on one node: DDP of a small MLP, 1 epoch. Each Train worker reads its data with
# a torch DataLoader with 2 worker processes (forked children: they use pids, not worker ports). Needs torch.
#   many:  num_workers = max(ports + 4, 40 * JOB_SCALE): more Train workers than worker ports. CPU per worker =
#          min(1, (cpus - 0.5) / num_workers), so they fit the CPUs of any host.
#          Some workers never start; the worker group start times out or hangs.
# The tuned half: pair_tuned.py train.
# No checkpoint: a checkpoint needs shared storage on a multi-node cluster.
# Usage: python pair_train.py many
import time

import ray.train
import ray.train.torch
from ray.train import FailureConfig, RunConfig, ScalingConfig
from ray.train.torch import TorchConfig, TorchTrainer

from paircommon import PROGRESS, SCALE, error_info, finish, start, target

ID = "pair_train"
mode = start(ID, 900)
cpus, ports, _ = target()
workers = int(max(ports + 4, 40 * SCALE))
worker_cpu = round(min(1, (cpus - 0.5) / workers), 4)


def train_func(config):
    import torch
    torch.manual_seed(0)
    x = torch.randn(2_000, 32)
    y = x @ torch.randn(32, 1)
    loader = ray.train.torch.prepare_data_loader(torch.utils.data.DataLoader(
        torch.utils.data.TensorDataset(x, y), batch_size=128, shuffle=True, num_workers=2))
    model = ray.train.torch.prepare_model(torch.nn.Sequential(torch.nn.Linear(32, 64), torch.nn.ReLU(), torch.nn.Linear(64, 1)))
    optimizer = torch.optim.SGD(model.parameters(), lr=0.01)
    total = 0.0
    for xb, yb in loader:
        loss = torch.nn.functional.mse_loss(model(xb), yb)
        optimizer.zero_grad()
        loss.backward()
        optimizer.step()
        total += loss.item()
    ray.train.report({"loss": total / len(loader)})


params = {"num_workers": workers, "cpu_per_worker": worker_cpu, "dataloader_workers": 2}
print(f"JOB_PARAMS {params}", flush=True)
PROGRESS.update(params)
try:
    t = time.time()
    res = TorchTrainer(train_func, scaling_config=ScalingConfig(num_workers=workers, use_gpu=False, resources_per_worker={"CPU": worker_cpu}),
                       torch_config=TorchConfig(backend="gloo", timeout_s=300),
                       run_config=RunConfig(name=f"pair_train_{mode}_{int(t)}", failure_config=FailureConfig(max_failures=0))).fit()
    seconds = time.time() - t
except Exception as e:
    finish(ID, mode, "ERROR", dict(error_info(e), progress=dict(PROGRESS)))
kind = "COMPLETED" if res.error is None else "ERROR"  # Train V2 keeps metrics only with a checkpoint: no loss check
finish(ID, mode, kind, dict(params, loss=(res.metrics or {}).get("loss"), error=str(res.error)[:500] if res.error else None,
                            seconds=round(seconds, 1)))
