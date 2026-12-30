# Ray libraries

Send your work with `ray job submit`. Read [Submit jobs](jobs.md).

| Library | One worker | Many workers | What to know |
|---|---|---|---|
| [Ray Core](core.md) | ✅ | ✅ | |
| [Ray Data](data.md) | 🟨 | 🟨 | Write the output to a cloud bucket. Files in a local output path stay on each worker. |
| [Ray Train](train.md) | 🟨 | ❌ | Write checkpoints to a cloud bucket. Training across workers fails behind the NAT of vast. Use one worker with many GPUs. |
| [Ray Tune](tune.md) | 🟨 | 🟨 | Write checkpoints to a cloud bucket. |
| [Ray Serve](serve.md) | ✅ | ✅ | |
| [RLlib](rllib.md) | ✅ | 🟨 | Put all learners on one worker. Learners across workers fail behind the NAT of vast. |

✅ works. 🟨 works with an extra change. ❌ the main use fails.

Each worker runs a limited number of Ray processes at the same time (*N*). With the defaults of each library, your work usually fits. Read [Many tasks or actors](many-tasks.md) for the exceptions.
