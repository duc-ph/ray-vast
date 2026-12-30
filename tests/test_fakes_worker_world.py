"""The port blocks of the fake worker world (tests/fakes/worker_world.py): test processes that run at the same time (the
parallel live suite runs the bootstrap and the container tests together) must never get the same ports."""
import itertools
import os
import subprocess
import sys
from pathlib import Path

from fakes.worker_world import PORT_LOCKS, World


def test_worlds_that_exist_at_the_same_time_get_port_blocks_that_do_not_overlap(tmp_path):
    worlds = [World(tmp_path / f"w{n}") for n in range(20)]
    try:
        blocks = sorted(w.port_base for w in worlds)
        assert all(b - a >= 67 for a, b in itertools.pairwise(blocks)), blocks
        # another process sees the blocks as taken, also before any world listens on them
        code = ("import sys; sys.path.insert(0, 'tests'); from fakes.worker_world import PORT_LOCKS, World; "
                f"w = World({str(tmp_path / 'other')!r}); print(w.port_base)")
        other = int(subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True).stdout)
        assert all(abs(other - b) >= 67 for b in blocks), (other, blocks)
    finally:
        for w in worlds:
            w.stop()


def test_a_stopped_world_gives_its_block_back(tmp_path):
    first = World(tmp_path / "a")
    first.start()
    inode = (PORT_LOCKS / f"{first.port_base}.lock").stat().st_ino

    def held_by_this_process():
        # Not "is the lock free": a test process that runs at the same time can take the block at once.
        # A line is `<n>: FLOCK ADVISORY WRITE <pid> <major>:<minor>:<inode> 0 EOF`.
        locks = [line.split() for line in Path("/proc/locks").read_text().splitlines()]
        return any(lock[4] == str(os.getpid()) and lock[5].endswith(f":{inode}") for lock in locks if lock[1] == "FLOCK")

    taken = held_by_this_process()
    first.stop()
    assert (taken, held_by_this_process()) == (True, False)
