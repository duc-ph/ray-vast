# Process-limit pair, RLlib: PPO on CartPole-v1 (new API stack, torch). Needs torch (runtime_env pip); the image has gymnasium.
#   many:  one node: num_env_runners = max(ports + 4, 40 * JOB_SCALE), 1 env per runner, CPU per runner
#          min(1, (cpus - 1) / runners), so they fit the CPUs of any host. Each env runner
#          is one worker process: more than the worker ports. Some runners never start; build or train hangs or fails,
#          or RLlib trains with the runners that started (kind DEGRADED).
# The tuned half: pair_tuned.py rllib.
# Usage: python pair_rllib.py many
import time

import ray

from paircommon import PROGRESS, SCALE, error_info, finish, start, target

ID = "pair_rllib"


def env_runners():
    """The number of ALIVE env runner actors (Ray state API)."""
    from ray.util.state import list_actors
    actors = list_actors(address=ray.get_runtime_context().gcs_address, filters=[("state", "=", "ALIVE")], limit=10000,
                         raise_on_missing_output=False)
    return sum("EnvRunner" in a.class_name for a in actors)


mode = start(ID, 900)
from ray.rllib.algorithms.ppo import PPOConfig  # after ray.init: the import is slow

cpus, ports, _ = target()
runners = int(max(ports + 4, 40 * SCALE))
runner_cpu = round(min(1, (cpus - 1) / runners), 4)
config = (PPOConfig().environment("CartPole-v1").training(train_batch_size_per_learner=2000, minibatch_size=250, num_epochs=1)
          .env_runners(num_env_runners=runners, num_envs_per_env_runner=1, num_cpus_per_env_runner=runner_cpu))
params = {"num_env_runners": runners, "num_envs_per_env_runner": 1, "num_cpus_per_env_runner": runner_cpu}
print(f"JOB_PARAMS {params}", flush=True)
PROGRESS.update(params, stage="build")
try:
    t = time.time()
    algo = config.build_algo()
    PROGRESS["stage"] = "train"
    started = env_runners()
    returns = (algo.train().get("env_runners") or {}).get("episode_return_mean")
    seconds = time.time() - t
    algo.stop()
except Exception as e:
    finish(ID, mode, "ERROR", dict(error_info(e), progress=dict(PROGRESS)))
# DEGRADED: RLlib trained with fewer env runners than it asked for (58 of 62 on 58 worker ports).
kind = "ERROR" if returns is None else ("DEGRADED" if started < runners else "COMPLETED")
finish(ID, mode, kind, dict(params, returns=returns, seconds=round(seconds, 1), env_runners_started=started))
