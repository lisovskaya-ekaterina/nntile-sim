"""Compare chunked LRU, Belady, LRP, and Global Planner configurations.

Example:
 python scripts/benchmark_nntile_graph.py examples/tasks_mbs1.rec \
   --capacities-mib 768 1024 1536 --h2d-gbps 12 --d2h-gbps 12 \
   --chunk-mib 1 --output results/global_comparison/benchmark.csv

Times are microseconds; GB/s is decimal GB/s (1000 bytes/microsecond).
"""
from __future__ import annotations

import argparse
import csv
import math
import sys
from dataclasses import asdict, replace
from pathlib import Path
from time import perf_counter

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))

from nntile_sim.core.activity import OVERLAPS, STATES, channel_activity
from nntile_sim.core.memory import memory_profile
from nntile_sim.core.ready_prefetch import STAT_FIELDS
from nntile_sim.core.reloads import STAT_FIELDS as RELOAD_FIELDS, reload_activity
from nntile_sim.parser import parse_tasks
from nntile_sim.core.engine import REACTIVE_POLICIES, Config, SimulationError
from nntile_sim.core.validation import require_valid
from nntile_sim.core.scheduling.bounds import bound_metrics, lower_bound_details
from nntile_sim.core.scheduling.lrp import LRP_POLICIES
from nntile_sim.core.scheduling.strategies import STRATEGIES_BY_POLICY
from nntile_sim.core.global_planner import schedule as global_schedule

MIB = 1024 ** 2
POLICIES = ('lru-demand', 'belady-demand', 'global-planner')
PREFETCH_COMPARISON = (*REACTIVE_POLICIES, 'global-planner')
LRP_COMPARISON = (*PREFETCH_COMPARISON[:-1],
                  *(policy for policy, (_, _, sorting, order) in LRP_POLICIES.items()
                    if not sorting and order == "consumer"),
                  'global-planner')
ALL_POLICIES = (*STRATEGIES_BY_POLICY, 'global-planner')
MEMORY_FIELDS = tuple(f'{kind}_{metric}' for kind in ('reserved', 'resident')
                      for metric in ('peak_bytes', 'mean_bytes', 'mean_pct'))
FIELDS = (
    'trace', 'tasks', 'capacity_mib', 'policy', 'chunk_mib', 'status',
    'makespan_us', 'speedup_vs_lru', 'compute_idle_us', 'compute_utilization_pct',
    'h2d_busy_us', 'h2d_utilization_pct', 'd2h_busy_us', 'd2h_utilization_pct',
    'h2d_bytes', 'd2h_bytes', 'peak_bytes', 'completed_jobs', 'error', 'h2d_gbps', 'd2h_gbps', 'compute_order',
    'validation', 'lower_bound_us', 'compute_bound_us', 'phase_bound_us', 'window_bound_us', 'active_bound',
    'bound_gap_us', 'bound_status', 'optimality_gap_pct', 'unavoidable_idle_lb_us', 'idle_gap_pct',
    *(f'state_{name}_us' for name in STATES),
    *(f'overlap_{name}_us' for name in OVERLAPS), *MEMORY_FIELDS, *STAT_FIELDS,
    'h2d_delta_vs_off_bytes', 'd2h_delta_vs_off_bytes',
    'missing_submit_time', 'victim', 'h2d', 'd2h', 'residency_end', 'deficit_evictions', 'voluntary_residency_ends', *RELOAD_FIELDS, 'lrp_h2d', 'h2d_plan_order', 'sorting', 'sorting_passes', 'planner_time_s', 'h2d_count', 'd2h_count',
)
EVENT_FIELDS = (
    'trace', 'capacity_mib', 'policy', 'lane', 'action', 'handle', 'job_id',
    'start_us', 'end_us', 'used_bytes_after',
)


def minimum_task_footprint(tasks, chunk_bytes):
    maximum = 0
    for task in tasks:
        sizes = {access.handle: access.size_bytes for access in task.accesses}.values()
        slots = sum((size + chunk_bytes - 1) // chunk_bytes for size in sizes)
        maximum = max(maximum, slots * chunk_bytes)
    return maximum


def benchmark(tasks, trace_name, capacities_mib, h2d_gbps, d2h_gbps,
              chunk_mib, compute_order, *, policies=POLICIES, on_lrp_eviction=None, collect_events=True):
    rows, event_rows = [], []
    if not math.isfinite(chunk_mib) or chunk_mib <= 0:
        raise ValueError('Chunk size must be positive and finite')
    chunk_bytes = round(chunk_mib * MIB)
    if chunk_bytes < 1:
        raise ValueError('Chunk size must be at least one byte')
    minimum = minimum_task_footprint(tasks, chunk_bytes)
    missing_submit_time = sum(t.submit_time is None for t in tasks)
    for capacity_mib in capacities_mib:
        capacity_bytes = round(capacity_mib * MIB)
        lru_makespan = None
        off_traffic = {}
        instance = None
        bounds = None
        for policy in policies:
            global_planner = policy == 'global-planner'
            strategy = None if global_planner else STRATEGIES_BY_POLICY[policy]
            reactive = strategy is not None and strategy.reactive
            row = dict.fromkeys(FIELDS, '')
            row.update(trace=trace_name, tasks=len(tasks), capacity_mib=capacity_mib,
                       h2d_gbps=h2d_gbps, d2h_gbps=d2h_gbps, compute_order=compute_order,
                       policy=policy, missing_submit_time=missing_submit_time, chunk_mib=chunk_bytes / MIB)
            if global_planner:
                row['sorting'] = 'Global Planner'
            else:
                row.update(victim=strategy.victim, h2d=strategy.h2d, d2h=strategy.d2h,
                           residency_end=strategy.residency_end_mode)
                if strategy.h2d == 'planned':
                    row['h2d_plan_order'] = strategy.h2d_plan_order
                if strategy.d2h == 'lrp':
                    row.update(lrp_h2d=strategy.h2d, sorting='ON' if strategy.sorting else 'OFF')
            if capacity_bytes < minimum:
                row.update(status='skipped', error='Capacity below maximum chunked task footprint')
                rows.append(row)
                continue
            try:
                if instance is None:
                    instance = Config(capacity_bytes, h2d_gbps * 1000.0, d2h_gbps * 1000.0,
                                      compute_order=compute_order, chunk_size_bytes=chunk_bytes)
                cfg = replace(instance, memory_policy=f'{strategy.victim}-demand',
                              ready_prefetch=strategy.h2d == 'prefetch') if reactive else instance
                started = perf_counter()
                result = (global_schedule(tasks, cfg) if global_planner
                          else strategy.run(tasks, cfg, on_eviction=on_lrp_eviction))
                planner_time_s = perf_counter() - started
                h2d_count = sum(event.lane == 'H2D' for event in result.events)
                d2h_count = sum(event.lane == 'D2H' for event in result.events)
                row['validation'] = 'failed'
                require_valid(tasks, cfg, result)
                row['validation'] = 'passed'
                if result.completed_jobs != len(tasks):
                    raise SimulationError('Incomplete task execution')
                if result.peak_bytes > capacity_bytes:
                    raise SimulationError('GPU capacity exceeded')
                if not math.isfinite(result.makespan_us) or result.makespan_us <= 0:
                    raise SimulationError('Invalid makespan')
                activity = channel_activity(result.events, result.makespan_us)
                busy = activity['busy_us']
                if busy['Compute'] > result.makespan_us + 1e-5:
                    raise SimulationError('Compute busy time exceeds makespan')
                if bounds is None:
                    bounds = lower_bound_details(tasks, instance)
                row.update(
                    **asdict(bounds), **bound_metrics(bounds, result.makespan_us),
                    **{f'state_{name}_us': time for name, time in activity['state_us'].items()},
                    **{f'overlap_{name}_us': time for name, time in activity['overlap_us'].items()},
                    **{f'{kind}_{metric}': value
                       for kind, series in memory_profile(tasks, cfg, result)['summary'].items()
                       for metric, value in series.items()},
                    **result.prefetch_stats,
                    status='ok', makespan_us=result.makespan_us,
                    sorting_passes=','.join(result.sorting_passes), planner_time_s=planner_time_s,
                    h2d_count=h2d_count, d2h_count=d2h_count,
                    compute_idle_us=max(0.0, result.makespan_us - busy['Compute']),
                    compute_utilization_pct=100 * busy['Compute'] / result.makespan_us,
                    h2d_busy_us=busy['H2D'],
                    h2d_utilization_pct=100 * busy['H2D'] / result.makespan_us,
                    d2h_busy_us=busy['D2H'],
                    d2h_utilization_pct=100 * busy['D2H'] / result.makespan_us,
                    h2d_bytes=result.h2d_bytes, d2h_bytes=result.d2h_bytes,
                    peak_bytes=result.peak_bytes, completed_jobs=result.completed_jobs,
                )
                if not global_planner:
                    row.update(voluntary_residency_ends=result.voluntary_residency_ends,
                               deficit_evictions=sum(event.action == 'DROP' for event in result.events)
                               - result.voluntary_residency_ends)
                row.update(reload_activity(tasks, cfg, result))
                if policy == 'lru-demand':
                    lru_makespan = result.makespan_us
                if lru_makespan is not None:
                    row['speedup_vs_lru'] = lru_makespan / result.makespan_us
                family = (cfg.memory_policy, strategy.residency_end_mode) if reactive else None
                if reactive and strategy.h2d == 'demand':
                    off_traffic[family] = (result.h2d_bytes, result.d2h_bytes)
                if cfg.ready_prefetch and family in off_traffic:
                    h2d_off, d2h_off = off_traffic[family]
                    row.update(h2d_delta_vs_off_bytes=result.h2d_bytes - h2d_off,
                               d2h_delta_vs_off_bytes=result.d2h_bytes - d2h_off)
                if collect_events:
                    for event in result.events:
                        event_rows.append(dict(
                            trace=trace_name, capacity_mib=capacity_mib, policy=policy,
                            lane=event.lane, action=event.action,
                            handle=event.handle or '', job_id=event.job_id or '',
                            start_us=event.start_us, end_us=event.end_us,
                            used_bytes_after=event.used_bytes_after,
                        ))
            except (SimulationError, ValueError, AssertionError, RuntimeError) as exc:
                row.update(status='error', error=f'{type(exc).__name__}: {exc}')
            rows.append(row)
    return rows, event_rows


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('trace', type=Path)
    parser.add_argument('--capacities-mib', nargs='+', type=float, required=True)
    parser.add_argument('--h2d-gbps', type=float, required=True)
    parser.add_argument('--d2h-gbps', type=float, required=True)
    parser.add_argument('--chunk-mib', type=float, default=0.75,
                        help='Chunk size in MiB shared by all configurations (default: 0.75)')
    parser.add_argument('--compute-order', choices=('topological', 'submit-time', 'trace'),
                        default='topological')
    parser.add_argument('--compare-prefetch', action='store_true', help='Compare OFF and ON for each reactive policy')
    parser.add_argument('--compare-lrp', action='store_true', help='Compare FIFO LRP, both reactive modes and Global Planner')
    parser.add_argument('--compare-all', action='store_true', help='Run all dashboard configurations')
    parser.add_argument('--compare-sorting', action='store_true', help='Compare LRP victim policies and Sorting OFF/ON with fixed H2D')
    parser.add_argument('--compare-h2d-plan', action='store_true',
                        help='Compare both planned H2D orders with LRP, for each victim and Sorting mode')
    parser.add_argument('--compare-d2h', action='store_true',
                        help='Compare eviction and production D2H for every H2D mode, with Sorting OFF')
    parser.add_argument('--compare-residency-end', action='store_true',
                        help='Compare Release Dead OFF and ON for every strategy combination')
    parser.add_argument('--compare-spill-idle', action='store_true',
                        help='Compare Release Dead with both idle-spill variants')
    parser.add_argument('--lrp-h2d', choices=('prefetch', 'planned'), default='prefetch',
                        help='H2D variant for --compare-sorting')
    parser.add_argument('--metrics-only', action='store_true', help='Skip the per-event CSV')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args(argv)
    values = (*args.capacities_mib, args.h2d_gbps, args.d2h_gbps, args.chunk_mib)
    if any(not math.isfinite(v) or v <= 0 for v in values):
        parser.error('Capacities, bandwidths, and chunk size must be positive finite numbers')
    if round(args.chunk_mib * MIB) < 1:
        parser.error('Chunk size must be at least one byte')
    try:
        tasks = parse_tasks(args.trace)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    if not tasks:
        parser.error('Trace contains no completed compute tasks')
    if args.compare_all:
        policies = ALL_POLICIES
    elif args.compare_spill_idle:
        policies = tuple(policy for policy, strategy in STRATEGIES_BY_POLICY.items()
                         if strategy.residency_end_mode != 'off')
    elif args.compare_residency_end:
        policies = tuple(policy for policy, strategy in STRATEGIES_BY_POLICY.items()
                         if strategy.residency_end_mode in ('off', 'release-dead'))
    elif args.compare_d2h:
        policies = tuple(policy for policy, strategy in STRATEGIES_BY_POLICY.items() if not strategy.sorting and not strategy.release_dead)
    elif args.compare_h2d_plan:
        policies = tuple(policy for policy, (_, prefetch, _, _) in LRP_POLICIES.items() if not prefetch)
    elif args.compare_sorting:
        policies = tuple(policy for policy, (_, prefetch, _, order) in LRP_POLICIES.items()
                         if order == 'consumer' and prefetch == (args.lrp_h2d == 'prefetch'))
    elif args.compare_lrp:
        policies = LRP_COMPARISON
    elif args.compare_prefetch:
        policies = PREFETCH_COMPARISON
    else:
        policies = POLICIES
    rows, event_rows = benchmark(tasks, args.trace.name, args.capacities_mib,
                                 args.h2d_gbps, args.d2h_gbps,
                                 args.chunk_mib, args.compute_order, policies=policies,
                                 collect_events=not args.metrics_only)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    events_path = args.output.with_name(args.output.stem + '_events.csv')
    exports = [(args.output, FIELDS, rows)]
    if not args.metrics_only:
        exports.append((events_path, EVENT_FIELDS, event_rows))
    for path, fields, data in exports:
        with path.open('w', newline='', encoding='utf-8') as stream:
            writer = csv.DictWriter(stream, fieldnames=fields)
            writer.writeheader()
            writer.writerows(data)
    footprint = minimum_task_footprint(tasks, round(args.chunk_mib * MIB))
    print(f'Trace: {args.trace} | tasks: {len(tasks)} | '
          f'max chunked task footprint: {footprint / MIB:.3f} MiB')
    for row in rows:
        value = (f"{float(row['makespan_us']) / 1e6:.6f} s"
                 if row['status'] == 'ok' else '-')
        print(f"{row['capacity_mib']:g} MiB | {row['policy']:14s} | "
              f"{row['status']:7s} | makespan={value} | {row['error']}")
    print(f'Metrics: {args.output}')
    if not args.metrics_only:
        print(f'Events:  {events_path}')
    return 1 if any(row['status'] == 'error' for row in rows) else 0


if __name__ == '__main__':
    raise SystemExit(main())
