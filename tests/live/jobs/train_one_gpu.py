# Ray Train (PyTorch), one worker, one GPU, 2 epochs of a small MLP, a checkpoint each epoch, the default storage_path (a local
# path on the head). Needs torch (pairs.TORCH_ENV).
# LIMIT: a storage error (the checkpoint is on a worker, storage_path on the head); the JSON keeps the error.
# FAIL: another error. PASS: fit returns with a checkpoint.
import os
import re
import tempfile
import time

import ray.train
import ray.train.torch
from ray.train import Checkpoint, FailureConfig, RunConfig, ScalingConfig
from ray.train.torch import TorchTrainer

from jobcommon import GPU, error_info, result, start, wait_for_nodes

ID = "train_one_gpu"
STORAGE_ERRORS = re.compile(r"(?i)storage|persistent|shared file ?system|checkpoint")


def train_func():
    import torch
    device = ray.train.torch.get_device()
    x = torch.randn(50_000, 64, device=device)
    y = x @ torch.randn(64, 1, device=device)
    model = ray.train.torch.prepare_model(torch.nn.Sequential(torch.nn.Linear(64, 128), torch.nn.ReLU(), torch.nn.Linear(128, 1)))
    optimizer = torch.optim.SGD(model.parameters(), lr=0.01)
    for epoch in range(2):
        for xb, yb in zip(x.split(256), y.split(256), strict=True):
            loss = torch.nn.functional.mse_loss(model(xb), yb)
            optimizer.zero_grad()
            loss.backward()
            optimizer.step()
        with tempfile.TemporaryDirectory() as d:
            torch.save(model.state_dict(), os.path.join(d, "model.pt"))
            ray.train.report({"epoch": epoch, "loss": loss.item(), "device": str(device)}, checkpoint=Checkpoint.from_directory(d))


start(ID, 2400)
wait_for_nodes(ID, nodes=1, gpus_per_node=GPU)
try:
    res = TorchTrainer(train_func, scaling_config=ScalingConfig(num_workers=1, use_gpu=GPU > 0),
                       run_config=RunConfig(name=f"{ID}_{int(time.time())}", failure_config=FailureConfig(max_failures=0))).fit()
except Exception as e:
    info = error_info(e)
    result(ID, "LIMIT" if STORAGE_ERRORS.search("\n".join(info["error_head"] + info["traceback_tail"])) else "FAIL", info)
result(ID, "PASS" if res.error is None and res.checkpoint else "FAIL",
       {"metrics": res.metrics, "checkpoint": res.checkpoint.path if res.checkpoint else None, "error": str(res.error)[:500]})
