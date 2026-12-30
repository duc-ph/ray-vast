"""The port blocks of the fake worker world (tests/fakes/worker_world.py): test processes that run at the same time (the
parallel live suite runs the bootstrap and the container tests together) must never get the same ports."""
import itertools
import subprocess
import sys

from fakes.worker_world import World


def test_worlds_that_exist_at_the_same_time_get_port_blocks_that_do_not_overlap(tmp_path):
    worlds = [World(tmp_path / f"w{n}") for n in range(20)]
    try:
        blocks = sorted(w.port_base for w in worlds)
        assert all(b - a >= 67 for a, b in itertools.pairwise(blocks)), blocks
        # another process sees the blocks as taken, also before any world listens on them
        code = ("import sys; sys.path.insert(0, 'tests'); from fakes.worker_world import World; "
                f"w = World({str(tmp_path / 'other')!r}); print(w.port_base)")
        other = int(subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True).stdout)
        assert all(abs(other - b) >= 67 for b in blocks), (other, blocks)
    finally:
        for w in worlds:
            w.stop()
