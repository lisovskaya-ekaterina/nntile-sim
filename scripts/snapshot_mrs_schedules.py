"""Write a digest of each complete schedule for regression comparison."""
from argparse import ArgumentParser
from csv import DictWriter
from hashlib import sha256
import json
from pathlib import Path

from nntile_sim.core.engine import Config
from nntile_sim.core.global_planner import schedule as global_schedule
from nntile_sim.core.scheduling.strategies import STRATEGIES_BY_POLICY
from nntile_sim.core.validation import require_valid
from nntile_sim.parser import parse_tasks


MIB = 1024**2
ALL_POLICIES = (*STRATEGIES_BY_POLICY, 'global-planner')


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument('trace', type=Path)
    parser.add_argument('--compute-order', required=True, choices=('topological', 'submit-time'))
    parser.add_argument('--policies', nargs='+', choices=ALL_POLICIES, default=ALL_POLICIES)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    bandwidth = {'tasks_mbs1.rec': 12, 'tasks_mbs4.rec': .4}.get(args.trace.name)
    if bandwidth is None:
        parser.error('Select tasks_mbs1.rec or tasks_mbs4.rec')
    tasks = parse_tasks(args.trace)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open('w', newline='', encoding='utf-8') as stream:
        writer = DictWriter(stream, fieldnames=('trace', 'compute_order', 'policy', 'makespan_us', 'events', 'sha256'))
        writer.writeheader()
        for policy in args.policies:
            strategy = STRATEGIES_BY_POLICY.get(policy)
            reactive = strategy is not None and strategy.reactive
            config = Config(768*MIB, bandwidth*1000, bandwidth*1000, args.compute_order,
                            chunk_size_bytes=3*MIB//4,
                            memory_policy=f'{strategy.victim}-demand' if reactive else 'lru-demand',
                            ready_prefetch=reactive and strategy.h2d == 'prefetch')
            result = global_schedule(tasks, config) if strategy is None else strategy.run(tasks, config)
            require_valid(tasks, config, result)
            events = [tuple(vars(event).values()) for event in result.events]
            payload = json.dumps(events, separators=(',', ':'), ensure_ascii=False)
            writer.writerow(dict(trace=args.trace.stem.removeprefix('tasks_'), compute_order=args.compute_order,
                                 policy=policy, makespan_us=result.makespan_us,
                                 events=len(events), sha256=sha256(payload.encode()).hexdigest()))
            stream.flush()


if __name__ == '__main__':
    main()
