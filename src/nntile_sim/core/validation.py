"""Independent checks for a completed Global Planner schedule."""
from bisect import bisect_right
from collections import defaultdict
from dataclasses import replace
from math import isfinite

from nntile_sim.chunks import split_into_chunks
from nntile_sim.core.engine import SimulationError, order_tasks
from nntile_sim.core.time_tolerance import TIME_TOLERANCE_US as EPS
from nntile_sim.core.time_tolerance import time_precedes, time_tolerance_us



def validate(tasks, cfg, result):
    errors = []
    def check(condition, message):
        if not condition and len(errors) < 25:
            errors.append(message)

    ordered = order_tasks(tasks, cfg.compute_order, cfg.custom_order)
    by_id = {t.job_id: t for t in ordered}
    sizes = {}
    first_read = {}
    for t in ordered:
        for a in t.accesses:
            sizes.setdefault(a.handle, a.size_bytes)
            check(sizes[a.handle] == a.size_bytes, f'inconsistent size: {a.handle}')
            first_read.setdefault(a.handle, a.reads_previous_value)
    overrides = dict(cfg.chunk_sizes_by_handle or ())
    chunks_by_handle = {h: split_into_chunks(h, size, overrides.get(h, cfg.chunk_size_bytes or size)) for h, size in sizes.items()}
    chunks = {f'{c.handle}:{c.index}': c for group in chunks_by_handle.values() for c in group}
    required = {t.job_id: {f'{c.handle}:{c.index}' for a in t.accesses for c in chunks_by_handle[a.handle]} for t in ordered}
    cpu = {f'{c.handle}:{c.index}' for h, group in chunks_by_handle.items() if first_read[h] for c in group}
    gpu = set()
    valid_gpu = set()  # Holds the current value after a completed H2D or GPU write.
    dirty = set()
    in_h2d = set()
    in_d2h = set()
    pinned = set()
    used = peak = 0
    jobs_started = set()
    jobs_done = set()
    job_starts = {}
    task_index = {t.job_id: i for i, t in enumerate(ordered)}
    uses = defaultdict(list)
    for i, t in enumerate(ordered):
        reads = {a.handle for a in t.accesses if a.reads_previous_value}
        for h in {a.handle for a in t.accesses}:
            uses[h].append((i, h in reads))
    last_started_index = -1
    lane_intervals = defaultdict(list)
    actions = []
    for e in result.events:
        if not (isfinite(e.start_us) and isfinite(e.end_us)):
            check(False, f'invalid event time: {e}')
            continue
        check(e.start_us >= -EPS and not time_precedes(e.end_us, e.start_us),
              f'invalid event time: {e}')
        if e.lane in ('Compute', 'H2D', 'D2H'):
            lane_intervals[e.lane].append((e.start_us, e.end_us, e))
        expected = None
        if e.lane == 'Compute' and e.job_id in by_id:
            expected = by_id[e.job_id].duration_us
        elif e.lane in ('H2D', 'D2H'):
            check(e.handle in chunks, f'unknown chunk: {e.handle}')
            if e.handle in chunks:
                rate = cfg.h2d_bytes_per_us if e.lane == 'H2D' else cfg.d2h_bytes_per_us
                expected = chunks[e.handle].size_bytes / rate
        if expected is not None:
            # Subtraction inherits the quantization of both timestamps.
            check(abs((e.end_us - e.start_us) - expected) <= time_tolerance_us(e.start_us, e.end_us),
                  f'{e.lane} duration mismatch: {e}')

        if e.lane == 'Compute':
            actions.extend([(e.start_us, 5, 'compute_start', e), (e.end_us, 0, 'compute_end', e)])
        elif e.lane == 'H2D':
            actions.extend([(e.start_us, 4, 'h2d_start', e), (e.end_us, 0, 'h2d_end', e)])
        elif e.lane == 'D2H':
            actions.extend([(e.start_us, 4, 'd2h_start', e), (e.end_us, 0, 'd2h_end', e)])
        elif e.action == 'DROP':
            actions.append((e.start_us, 2, 'drop', e))
        elif e.action == 'ALLOC':
            actions.append((e.start_us, 3, 'alloc', e))
        else:
            check(False, f'unknown event: {e}')

    for lane, intervals in lane_intervals.items():
        intervals.sort(key=lambda v: (v[0], v[1]))
        for prev, cur in zip(intervals, intervals[1:]):
            check(not time_precedes(cur[0], prev[1]), f'{lane} lane overlap: {prev[2]} / {cur[2]}')

    # At equal timestamps, completed transfers/compute release locks first.
    # DROP precedes ALLOC; H2D reserves memory at transfer start.
    for time, _, action, e in sorted(actions, key=lambda x: (x[0], x[1])):
        key = e.handle
        if action == 'compute_end':
            t = by_id.get(e.job_id)
            if t:
                for a in t.accesses:
                    if a.writes_value:
                        for c in chunks_by_handle[a.handle]:
                            ck = f'{c.handle}:{c.index}'
                            check(ck in gpu, f'write output absent at {time}: {ck}')
                            valid_gpu.add(ck)
                            dirty.add(ck)
                            cpu.discard(ck)
                pinned.difference_update(required[t.job_id])
                jobs_done.add(t.job_id)
        elif action == 'h2d_end':
            check(key in in_h2d, f'H2D completion without start: {key}')
            in_h2d.discard(key)
            valid_gpu.add(key)
        elif action == 'd2h_start':
            check(key in gpu, f'D2H of nonresident chunk at {time}: {key}')
            check(key in valid_gpu, f'D2H of unready chunk at {time}: {key}')
            check(key not in pinned, f'D2H of pinned chunk at {time}: {key}')
            check(key not in in_d2h, f'Duplicate D2H at {time}: {key}')
            in_d2h.add(key)
        elif action == 'd2h_end':
            check(key in in_d2h, f'D2H completion without start: {key}')
            in_d2h.discard(key)
            cpu.add(key)
            dirty.discard(key)
        elif action == 'drop':
            check(key in gpu, f'DROP of nonresident chunk at {time}: {key}')
            check(key not in pinned, f'DROP pinned chunk at {time}: {key}')
            check(key not in in_h2d | in_d2h, f'DROP during transfer at {time}: {key}')
            # Dirty chunks with no future read can be discarded; check future reads below.
            if key in dirty:
                uses_of_handle = uses[chunks[key].handle]
                nxt = bisect_right(uses_of_handle, (last_started_index, True))
                future_reads = nxt < len(uses_of_handle) and uses_of_handle[nxt][1]
                check(not future_reads, f'dirty chunk discarded before future read at {time}: {key}')
            if key in gpu:
                gpu.remove(key)
                valid_gpu.discard(key)
                dirty.discard(key)
                used -= chunks[key].reserved_bytes
        elif action in ('alloc', 'h2d_start'):
            check(key in chunks, f'unknown chunk: {key}')
            if key not in chunks:
                continue
            check(key not in gpu, f'double allocation at {time}: {key}')
            if action == 'h2d_start':
                check(key in cpu, f'H2D without valid CPU data at {time}: {key}')
                in_h2d.add(key)
            gpu.add(key)
            used += chunks[key].reserved_bytes
            peak = max(peak, used)
            check(used <= cfg.capacity_bytes, f'GPU capacity exceeded at {time}: {used} > {cfg.capacity_bytes}')
        elif action == 'compute_start':
            t = by_id.get(e.job_id)
            check(t is not None, f'unknown job: {e.job_id}')
            if not t:
                continue
            check(task_index[t.job_id] == len(jobs_started), f'Compute order violation: {t.job_id}')
            check(t.job_id not in jobs_started, f'duplicate Compute: {t.job_id}')
            check(all(dep not in by_id or dep in jobs_done for dep in t.depends_on), f'dependency violation: {t.job_id}')
            for ck in required[t.job_id]:
                check(ck in gpu and ck not in in_h2d, f'Compute {t.job_id} missing/not ready chunk at {time}: {ck}')
                check(ck not in in_d2h, f'Compute {t.job_id} races D2H: {ck}')
            for a in t.accesses:
                if a.reads_previous_value:
                    for c in chunks_by_handle[a.handle]:
                        ck = f'{c.handle}:{c.index}'
                        check(ck in valid_gpu, f'Compute {t.job_id} reads unavailable value: {ck}')
            pinned.update(required[t.job_id])
            jobs_started.add(t.job_id)
            last_started_index = max(last_started_index, task_index[t.job_id])
            job_starts[t.job_id] = time

    check(len(jobs_done) == len(tasks), f'completed jobs: {len(jobs_done)} != {len(tasks)}')
    check(result.completed_jobs == len(jobs_done), 'completed_jobs metric mismatch')
    check(result.peak_bytes == peak, f'peak_bytes metric mismatch: {result.peak_bytes} != {peak}')
    max_end = max((e.end_us for e in result.events), default=0)
    check(isfinite(result.makespan_us) and
          abs(result.makespan_us - max_end) <= time_tolerance_us(result.makespan_us, max_end),
          f'makespan metric mismatch: {result.makespan_us} != {max_end}')
    check(result.h2d_bytes == sum(chunks[e.handle].size_bytes for e in result.events if e.lane == 'H2D' and e.handle in chunks), 'H2D bytes mismatch')
    check(result.d2h_bytes == sum(chunks[e.handle].size_bytes for e in result.events if e.lane == 'D2H' and e.handle in chunks), 'D2H bytes mismatch')
    return errors, peak


def check_versions(tasks, cfg, result):
    sizes = {}
    for task in tasks:
        for access in task.accesses:
            sizes[access.handle] = access.size_bytes

    overrides = dict(cfg.chunk_sizes_by_handle or ())
    chunks_by_handle = {
        handle: [
            f"{c.handle}:{c.index}"
            for c in split_into_chunks(handle, size, overrides.get(handle, cfg.chunk_size_bytes or size))
        ]
        for handle, size in sizes.items()
    }

    by_id = {str(t.job_id): t for t in tasks}

    # Timeline events:
    # Compute reads/writes occupy the entire Compute interval.
    # D2H reads the GPU version throughout its transfer interval.
    # H2D and ALLOC begin a new GPU residency interval.
    computes_by_chunk = defaultdict(list)
    d2h_by_chunk = defaultdict(list)
    residency_by_chunk = defaultdict(list)

    for event in result.events:
        if event.lane == "Compute":
            task = by_id[str(event.job_id)]
            for access in task.accesses:
                for key in chunks_by_handle[access.handle]:
                    computes_by_chunk[key].append((
                        event.start_us,
                        event.end_us,
                        access.writes_value,
                        event.job_id,
                    ))

        elif event.lane == "D2H":
            d2h_by_chunk[event.handle].append(event)

        elif event.lane == "H2D":
            residency_by_chunk[event.handle].append(
                (event.start_us, "LOAD")
            )

        elif event.action == "ALLOC":
            residency_by_chunk[event.handle].append(
                (event.start_us, "ALLOC")
            )

        elif event.action == "DROP":
            residency_by_chunk[event.handle].append(
                (event.start_us, "DROP")
            )

    errors = []
    checked = 0

    for key, transfers in d2h_by_chunk.items():
        computes = computes_by_chunk[key]
        # At the same timestamp the old reservation ends before the new one starts.
        residency = sorted(residency_by_chunk[key], key=lambda item: (item[0], item[1] != "DROP"))

        for transfer in transfers:
            checked += 1
            start = transfer.start_us
            end = transfer.end_us

            # D2H cannot overlap any Compute using the same chunk.
            for cstart, cend, writes, job_id in computes:
                if time_precedes(start, cend) and time_precedes(cstart, end):
                    errors.append(
                        f"{key}: D2H [{start:.3f}, {end:.3f}] "
                        f"overlaps Compute {job_id} "
                        f"[{cstart:.3f}, {cend:.3f}]"
                    )
                    break

            # D2H must stay inside one GPU residency interval.
            resident = False
            for timestamp, action in residency:
                if time_precedes(start, timestamp):
                    break
                resident = action != "DROP"

            if not resident:
                errors.append(
                    f"{key}: D2H starts without GPU residency "
                    f"at {start:.3f}"
                )

            for timestamp, action in residency:
                if time_precedes(start, timestamp) and time_precedes(timestamp, end):
                    errors.append(
                        f"{key}: {action} during D2H "
                        f"at {timestamp:.3f}"
                    )
                    break

            if len(errors) >= 25:
                return checked, errors

    return checked, errors


def require_valid(tasks, cfg, result, *, whole_handles=False):
    if whole_handles:
        # The reactive modes name whole handles; the shared validator names
        # the corresponding single chunk. Preserve the original event log.
        result = replace(result, events=[
            replace(event, handle=f'{event.handle}:0') if event.handle is not None else event
            for event in result.events
        ])
    errors, _ = validate(tasks, cfg, result)
    if not errors:
        _, errors = check_versions(tasks, cfg, result)
    if errors:
        raise SimulationError("Global Planner validation failed: " + " | ".join(errors[:5]))
