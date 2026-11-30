"""Run one control case of the LRP victim-policy study and export its CSV files."""
from argparse import ArgumentParser
from bisect import bisect_right
from collections import defaultdict
from csv import DictWriter
from hashlib import sha256
import json
from pathlib import Path

from benchmark_nntile_graph import FIELDS, LRP_POLICIES, MIB, benchmark, parse_tasks
from nntile_sim.chunks import split_into_chunks
from nntile_sim.core.scheduling.mrs import score

CAPACITY = 768 * MIB
CHUNK = 3 * MIB // 4


def write_rows(path, fields, rows):
    with path.open('w', newline='', encoding='utf-8') as stream:
        writer = DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def chunk_tables(tasks):
    sizes = {access.handle: access.size_bytes for task in tasks for access in task.accesses}
    chunks = {handle: split_into_chunks(handle, size, CHUNK) for handle, size in sizes.items()}
    info = {f'{h}:{c.index}': c for h, group in chunks.items() for c in group}
    required = {task.job_id: {f'{a.handle}:{c.index}' for a in task.accesses for c in chunks[a.handle]}
                for task in tasks}
    written = {task.job_id: {a.handle for a in task.accesses if a.writes_value} for task in tasks}
    return info, required, written


def diagnose(events, info, required, written):
    # Read the final schedule, including any changes from Sorting.
    admissions = defaultdict(list)
    reservations = {0.0: 0}
    loads = []
    computes = []
    version_changes = []
    for event in events:
        lane, action, key = event['lane'], event['action'], event['handle']
        start, end = event['start_us'], event['end_us']
        if action in ('LOAD', 'ALLOC', 'DROP'):
            reservations[start] = event['used_bytes_after']
        if action in ('LOAD', 'ALLOC'):
            admissions[key].append((start, action == 'LOAD'))
        if lane == 'H2D':
            loads.append((start, end))
            version_changes.append((start, 2, key))
        elif action == 'DROP':
            version_changes.append((start, 1, key))
        elif lane == 'Compute':
            job = event['job_id']
            computes.append((start, end, job))
            version_changes.append((end, 0, job))

    evicted = set()
    versions = {}
    reload_bytes = reload_count = 0
    for _, phase, key in sorted(version_changes):
        if phase == 0:
            versions.update(dict.fromkeys(written[key], key))
        else:
            chunk = info[key]
            version = (key, versions.get(chunk.handle))
            if phase == 1:
                evicted.add(version)
            elif version in evicted:
                evicted.remove(version)
                reload_count += 1
                reload_bytes += chunk.size_bytes

    # A capacity-blocked interval has a pending next-task admission that cannot
    # fit. For LOAD, require H2D to be idle so lane contention alone is excluded.
    # Measure the union by following the earliest still-pending admission.
    h2d_starts = [start for start, _ in loads]
    memory_times = sorted(reservations)
    boundaries = sorted(set(memory_times).union(h2d_starts, (end for _, end in loads)))
    idle_memory = 0.0
    previous_end = 0.0
    for start, end, job in computes:
        if start > previous_end:
            pending = []
            for key in required[job]:
                visits = admissions[key]
                visit = bisect_right(visits, (start, True)) - 1
                ready, is_load = visits[visit]
                if ready > previous_end:
                    pending.append((ready, key, is_load))
            left = previous_end
            for ready, key, is_load in sorted(pending):
                if ready <= left:
                    continue
                pos = bisect_right(boundaries, left)
                while left < ready:
                    right = min(ready, boundaries[pos]) if pos < len(boundaries) else ready
                    used = reservations[memory_times[bisect_right(memory_times, left) - 1]]
                    slot = bisect_right(h2d_starts, left) - 1
                    lane_free = not is_load or slot < 0 or loads[slot][1] <= left
                    if lane_free and used + info[key].reserved_bytes > CAPACITY:
                        idle_memory += right - left
                    left = right
                    pos += 1
        previous_end = end
    return dict(reload_count=reload_count, reload_bytes=reload_bytes,
                compute_idle_capacity_blocked_us=idle_memory)


def event_digest(events):
    keys = ('lane', 'action', 'handle', 'job_id', 'start_us', 'end_us', 'used_bytes_after')
    rows = [tuple(None if event[k] == '' else event[k] for k in keys) for event in events]
    return sha256(json.dumps(rows, separators=(',', ':'), ensure_ascii=False).encode()).hexdigest()


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument('trace', type=Path)
    parser.add_argument('--compute-order', required=True, choices=('topological', 'submit-time'))
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    bandwidth = {'tasks_mbs1.rec': 12, 'tasks_mbs4.rec': .4}.get(args.trace.name)
    if bandwidth is None:
        parser.error('Select tasks_mbs1.rec or tasks_mbs4.rec')
    tasks = parse_tasks(args.trace)
    tables = chunk_tables(tasks)
    args.output.mkdir(parents=True, exist_ok=True)

    metrics, samples = [], {}
    for policy, (victim, prefetch, sorting, order) in LRP_POLICIES.items():
        if order != 'consumer':
            continue
        totals = dict(evictions=0, evicted_payload_bytes=0, released_reserved_bytes=0,
                      clean_evictions=0, dirty_evictions=0, required_writebacks=0,
                      required_writeback_bytes=0)
        decisions = [] if not prefetch and not sorting else None

        def on_eviction(job, incoming, deficit, deadline, chosen, dirty, last_used):
            totals['evictions'] += 1
            totals['evicted_payload_bytes'] += chosen.payload_bytes
            totals['released_reserved_bytes'] += chosen.reserved_bytes
            totals['dirty_evictions' if dirty else 'clean_evictions'] += 1
            if chosen.needs_writeback:
                totals['required_writebacks'] += 1
                totals['required_writeback_bytes'] += chosen.payload_bytes
            if decisions is not None:
                decisions.append((job, incoming, deficit, deadline, chosen, dirty, last_used))

        (row,), events = benchmark(tasks, args.trace.name, [768], bandwidth, bandwidth, .75,
                                   args.compute_order, policies=(policy,), on_lrp_eviction=on_eviction)
        if row['status'] != 'ok' or row['validation'] != 'passed':
            raise RuntimeError(f'{policy}: {row["error"]}')
        assert totals['evictions'] == sum(event['action'] == 'DROP' for event in events)
        assert totals['required_writebacks'] == row['d2h_count']
        assert totals['required_writeback_bytes'] == row['d2h_bytes']
        row.update(totals, **diagnose(events, *tables), events=len(events), sha256=event_digest(events))
        metrics.append(row)
        if decisions is not None:
            samples[victim] = decisions
        print(args.trace.name, args.compute_order, policy, row['makespan_us'], flush=True)
    write_rows(args.output / 'metrics.csv', tuple(metrics[0]), metrics)

    # Stop at the first different victim. Up to this point the full plans
    # have seen exactly the same earlier evictions and candidate states.
    examples = []
    for sequence, decisions in enumerate(zip(*samples.values()), 1):
        if len({chosen.key for _, _, _, _, chosen, _, _ in decisions}) < 2:
            continue
        assert len({(job, incoming, deficit, deadline) for job, incoming, deficit, deadline, *_ in decisions}) == 1
        for policy, (job, incoming, deficit, deadline, chosen, dirty, last_used) in zip(samples, decisions):
            components = score(chosen, deficit, deadline, bandwidth * 1000, bandwidth * 1000)
            examples.append(dict(trace=args.trace.name, compute_order=args.compute_order, eviction=sequence,
                                 job=job, incoming=f'{incoming[0]}:{incoming[1]}', deficit_bytes=deficit,
                                 deadline_us=deadline, policy=policy, dirty=dirty, last_used_index=last_used,
                                 **chosen._asdict(), fits_deficit=components[0], negative_release_us=components[1],
                                 slack_us=components[2]))
        break
    if examples:
        write_rows(args.output / 'examples.csv', tuple(examples[0]), examples)


if __name__ == '__main__':
    main()
