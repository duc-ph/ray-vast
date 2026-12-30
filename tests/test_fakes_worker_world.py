"""The port blocks of the fake worker world (tests/fakes/worker_world.py): test processes that run at the same time (the
parallel live suite runs the bootstrap and the container tests together) must never get the same ports."""
import itertools
import subprocess
import sys

from fakes.worker_world import reserve_ports


def test_port_blocks_that_are_held_at_the_same_time_do_not_overlap():
    held = [reserve_ports(67) for _ in range(20)]
    try:
        blocks = sorted(base for base, _ in held)
        assert all(b - a >= 67 for a, b in itertools.pairwise(blocks)), blocks
        # another process sees the blocks as taken, also before anything listens on them
        code = "import sys; sys.path.insert(0, 'tests'); from fakes.worker_world import reserve_ports; print(reserve_ports(67)[0])"
        other = int(subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True).stdout)
        assert all(abs(other - b) >= 67 for b in blocks), (other, blocks)
    finally:
        for _, lock in held:
            lock.close()
