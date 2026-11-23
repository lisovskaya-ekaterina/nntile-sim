"""Validate global planner events, memory, dependencies, and D2H safety."""
import argparse
from nntile_sim.parser import parse_tasks
from nntile_sim.core.validation import validate, check_versions
from nntile_sim.core.engine import Config
from nntile_sim.core.exact_small import exact_us
from nntile_sim.core import global_planner
from nntile_sim.core.scheduling.bounds import compute_gaps, lower_bound_us

TRACE = 'examples/tasks_mbs1.rec'
CAPACITY = 768 * 1024 * 1024
CHUNK = 768 * 1024
EPS = 1e-6


def main():
    parser = argparse.ArgumentParser(description="Validate the chunked global planner")
    parser.add_argument("trace", nargs="?", default=TRACE)
    parser.add_argument("--exact", action="store_true", help="exhaustive search on tiny traces")
    args = parser.parse_args()
    tasks = parse_tasks(args.trace)
    cfg = Config(CAPACITY, 12000, 12000, chunk_size_bytes=CHUNK)
    result = global_planner.schedule(tasks, cfg)
    bound = lower_bound_us(tasks, cfg)
    print(f"Lower bound {bound / 1e6:.6f} s, gap {max(0.0, result.makespan_us-bound)/1000:.6f} ms")
    for job, idle, blockers in compute_gaps(tasks, result):
        print(f"Compute {job} waited {idle:.3f} us, simultaneous completions: {blockers}")
    if args.exact:
        print(f"Exact optimum {float(exact_us(tasks, cfg)):.6f} us")
    errors, _ = validate(tasks, cfg, result)
    checked, conflicts = check_versions(tasks, cfg, result)
    if errors or conflicts:
        raise RuntimeError((errors + conflicts)[:5])
    busy = sum(t.duration_us for t in tasks)
    idle_us = max(0.0, result.makespan_us - busy)
    print(f'Compute idle {idle_us / 1000:.6f} ms')
    print(global_planner.__name__, len(tasks), f'{result.makespan_us / 1e6:.6f} s',
          f'Compute {100 * busy / result.makespan_us:.4f}%',
          f'peak {result.peak_bytes / 2**20:.2f} MiB',
          f'H2D/D2H {result.h2d_bytes / 2**20:.2f}/{result.d2h_bytes / 2**20:.2f} MiB',
          f'{checked} D2H checked, PASS', flush=True)


if __name__ == '__main__':
    main()
