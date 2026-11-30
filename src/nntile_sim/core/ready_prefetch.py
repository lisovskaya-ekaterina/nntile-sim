"""Reactive LRU/Belady with H2D for dependency-ready tasks."""
from collections import defaultdict, deque
from dataclasses import dataclass

from .engine import MRS_DEMAND, Event, SimulationError, SimulationResult
from .scheduling.mrs import Candidate, ideal_compute_boundaries, select_victim
from .scheduling.residency_end import ResidencyEnd, SpillDrops


@dataclass(frozen=True)
class Transfer:
    end: float
    key: str
    version: int
    prefetched: bool = False


COUNTERS = ('loaded', 'used', 'evicted_unused', 'reload', 'overwritten_unused', 'unused_at_end')
STAT_FIELDS = tuple(f'prefetch_{name}_{unit}' for name in COUNTERS for unit in ('count', 'bytes'))


def schedule_ready_prefetch(tasks, cfg, chunks_by_handle=None, *, residency_end=ResidencyEnd()):
    """Run a fixed Compute order and schedule at transfer and Compute boundaries."""
    sizes = {}
    for task in tasks:
        for access in task.accesses:
            if access.size_bytes <= 0 or sizes.setdefault(access.handle, access.size_bytes) != access.size_bytes:
                raise SimulationError(f'Invalid or inconsistent size for {access.handle}')

    chunked = chunks_by_handle is not None
    payload = {} if chunked else sizes.copy()
    allocation = {} if chunked else sizes.copy()
    chunk_order = {}
    keys = {handle: [handle] for handle in sizes}
    if chunked:
        for handle, chunks in chunks_by_handle.items():
            keys[handle] = []
            for chunk in chunks:
                key = f'{handle}:{chunk.index}'
                keys[handle].append(key)
                chunk_order[key] = chunk.key
                payload[key] = chunk.size_bytes
                allocation[key] = (chunk.reserved_bytes if cfg.chunk_allocation == 'fixed-slot'
                                   else chunk.size_bytes)

    indices = {task.job_id: i for i, task in enumerate(tasks)}
    successors = defaultdict(list)
    pending = []
    required, reads, writes, preparation = [], [], [], []
    producers = {}
    cpu = {}
    future = defaultdict(deque)
    for i, task in enumerate(tasks):
        predecessors = {indices[dep] for dep in task.depends_on if dep in indices}
        pending.append(len(predecessors))
        for pred in predecessors:
            successors[pred].append(i)
        accesses = {a.handle: a for a in task.accesses}
        task_keys = [key for handle in accesses for key in keys[handle]]
        if chunked:
            task_keys.sort(key=chunk_order.__getitem__)
        preparation.append(task_keys)
        task_reads, task_writes = {}, set()
        for access in accesses.values():
            for key in keys[access.handle]:
                if access.reads_previous_value:
                    if key not in producers:
                        cpu[key] = -1  # Version provided by the trace's initial CPU state.
                    task_reads[key] = producers.get(key, -1)
                if access.writes_value:
                    task_writes.add(key)
        required.append(set(task_keys))
        reads.append({key: task_reads[key] for key in task_keys if key in task_reads})
        writes.append(task_writes)
        for key in task_keys:
            future[key].append(i)
        producers.update(dict.fromkeys(task_writes, i))
        if sum(allocation[key] for key in task_keys) > cfg.capacity_bytes:
            raise SimulationError(f'Task {task.job_id} requires more GPU memory than capacity')
    if cfg.memory_policy == MRS_DEMAND:
        ideal = ideal_compute_boundaries(tasks)
    ready = {i for i, count in enumerate(pending) if not count}
    gpu = {}  # A reserved output has version None until its Compute completes.
    last_touch = {}
    unused_prefetch = {}
    prefetched_resident = set()
    evicted_prefetch = set()
    stats = dict.fromkeys(STAT_FIELDS, 0)
    events = []
    now = 0.0
    used = peak = h2d_bytes = d2h_bytes = 0
    next_idx = 0
    compute_end = None
    running = None
    h2d = d2h = None
    spill_drops = SpillDrops() if residency_end.spill_idle else None
    pending_drops = {}
    voluntary_ends = 0

    def count(category, key):
        stats[f'prefetch_{category}_count'] += 1
        stats[f'prefetch_{category}_bytes'] += payload[key]

    def reserve(key):
        nonlocal used, peak
        used += allocation[key]
        peak = max(peak, used)
        gpu[key] = None

    def load(key, version, prefetched):
        nonlocal h2d, h2d_bytes
        reserve(key)
        h2d = Transfer(now + payload[key] / cfg.h2d_bytes_per_us, key, version, prefetched)
        events.append(Event('H2D', 'LOAD', key, None, now, h2d.end, used))
        h2d_bytes += payload[key]
        if prefetched:
            count('loaded', key)
        if (key, version) in evicted_prefetch:
            evicted_prefetch.remove((key, version))
            count('reload', key)

    def drop(key, reason=None):
        nonlocal used
        version = gpu.pop(key)
        used -= allocation[key]
        if key in unused_prefetch:
            del unused_prefetch[key]
            count('evicted_unused', key)
        if key in prefetched_resident:
            prefetched_resident.remove(key)
            evicted_prefetch.add((key, version))
        events.append(Event('Memory', 'DROP', key, None, now, now, used))
        if spill_drops is not None:
            spill_drops.record(key, reason)

    def needs_writeback(key):
        return bool(future[key]) and cpu.get(key) != gpu[key]

    def mrs_candidate(key):
        nxt = future[key][0] if future[key] else None
        return Candidate(chunk_order[key], allocation[key], payload[key],
                         ideal[last_touch.get(key, -1) + 1], needs_writeback(key),
                         nxt if nxt is not None else float('inf'),
                         ideal[nxt] if nxt is not None else float('inf'),
                         nxt is not None and key in reads[nxt])

    def evict(deficit):
        nonlocal d2h, d2h_bytes
        candidates = gpu.keys() - required[next_idx]
        if h2d is not None:
            candidates.discard(h2d.key)
        if not candidates:
            raise SimulationError(f'No evictable data before task {tasks[next_idx].job_id}')
        def tie(key):
            return chunk_order[key] if chunked else key

        if cfg.memory_policy == MRS_DEMAND:
            handle, index = select_victim(map(mrs_candidate, candidates), deficit, ideal[next_idx],
                                          cfg.h2d_bytes_per_us, cfg.d2h_bytes_per_us)
            victim = f'{handle}:{index}'
        elif cfg.memory_policy == 'belady-demand':
            victim = max(candidates, key=lambda k: (
                future[k][0] if future[k] else float('inf'), -payload[k] if chunked else 0, tie(k)))
        else:
            victim = min(candidates, key=lambda k: (
                last_touch.get(k, -1), payload[k] if chunked else 0, tie(k)))

        end_residency(victim)

    def end_residency(key):
        nonlocal d2h, d2h_bytes
        if needs_writeback(key):
            d2h = Transfer(now + payload[key] / cfg.d2h_bytes_per_us, key, gpu[key])
            d2h_bytes += payload[key]
            events.append(Event('D2H', 'UNLOAD', key, None, now, d2h.end, used))
        else:
            drop(key)

    def prepare_head():
        waiting = False
        for key in preparation[next_idx]:
            if key in pending_drops:
                waiting = True
                continue
            version = reads[next_idx].get(key)
            if key in gpu:
                if version is not None and gpu[key] != version:
                    if h2d is None or h2d.key != key or h2d.version != version:
                        raise SimulationError(f'Incorrect GPU version of {key}')
                    waiting = True
                continue
            if version is not None and h2d is not None:
                waiting = True
                continue
            while used + allocation[key] > cfg.capacity_bytes and d2h is None:
                evict(used + allocation[key] - cfg.capacity_bytes)
            if used + allocation[key] > cfg.capacity_bytes:
                waiting = True
                continue
            if version is not None:
                if cpu.get(key) != version:
                    raise SimulationError(f'No valid CPU version of {key}')
                load(key, version, prefetched=False)
                waiting = True
            else:
                reserve(key)
                events.append(Event('Memory', 'ALLOC', key, None, now, now, used))
        return not waiting

    def prefetch():
        if next_idx == len(tasks) or h2d is not None:
            return
        free = cfg.capacity_bytes - used
        if not free:
            return
        head = required[next_idx]
        head_budget = sum(allocation[key] for key in head - gpu.keys())
        for i in sorted(ready):
            for key, version in reads[i].items():
                if key in gpu or cpu.get(key) != version:
                    continue
                if i == next_idx:
                    if allocation[key] <= free:
                        load(key, version, prefetched=True)
                    return
                # A head input uses its own budget. The transfer must still end
                # before the running task completes if the target is farther away.
                spare = free if key in head and reads[next_idx].get(key) == version else free - head_budget
                if allocation[key] > spare:
                    continue
                if now + payload[key] / cfg.h2d_bytes_per_us <= compute_end:
                    load(key, version, prefetched=True)
                    return

    while next_idx < len(tasks) or running is not None or pending_drops:
        if pending_drops and d2h is None:
            end_residency(next(iter(pending_drops)))
        if running is None and next_idx < len(tasks) and prepare_head():
            running = next_idx
            ready.remove(running)
            for key in required[running]:
                future[key].popleft()
            for key in reads[running]:
                if key in unused_prefetch:
                    del unused_prefetch[key]
                    count('used', key)
            compute_end = now + tasks[running].duration_us
            events.append(Event('Compute', tasks[running].name, None, tasks[running].job_id,
                                now, compute_end, used))
            next_idx += 1
        if running is not None and compute_end > now:
            prefetch()

        times = [t for t in (compute_end, h2d.end if h2d else None, d2h.end if d2h else None)
                 if t is not None]
        if not times:
            raise SimulationError('Dependency-ready prefetch scheduler stalled')
        now = min(times)
        if d2h is not None and d2h.end == now:
            cpu[d2h.key] = d2h.version
            drop(d2h.key, pending_drops.pop(d2h.key, None))
            d2h = None
        if h2d is not None and h2d.end == now:
            gpu[h2d.key] = h2d.version
            if h2d.prefetched:
                unused_prefetch[h2d.key] = h2d.version
                prefetched_resident.add(h2d.key)
            h2d = None
        if running is not None and compute_end == now:
            for key in writes[running]:
                if key in unused_prefetch:
                    del unused_prefetch[key]
                    count('overwritten_unused', key)
                prefetched_resident.discard(key)
                gpu[key] = running
                cpu.pop(key, None)
            for key in required[running]:
                last_touch[key] = running
            if residency_end.release_dead:
                pressure = False
                if residency_end.require_next_pressure and next_idx < len(tasks):
                    missing = required[next_idx] - gpu.keys()
                    pressure = used + sum(allocation[key] for key in missing) > cfg.capacity_bytes
                finished = preparation[running]
                if residency_end.spill_idle:
                    handles = dict.fromkeys(a.handle for a in tasks[running].accesses)
                    finished = [key for handle in handles for key in keys[handle]]
                if residency_end.smallest_first:
                    finished = sorted(finished, key=payload.__getitem__)
                for key in finished:
                    nxt = future[key][0] if future[key] else float('inf')
                    reason = residency_end.reason(
                        job_id=tasks[running].job_id, handle=chunk_order[key][0] if chunked else key,
                        task_index=running, next_index=nxt,
                        next_reads=nxt != float('inf') and key in reads[nxt], next_pressure=pressure)
                    if reason is not None:
                        voluntary_ends += 1
                        if needs_writeback(key):
                            pending_drops[key] = reason
                        else:
                            drop(key, reason)
            for successor in successors[running]:
                pending[successor] -= 1
                if pending[successor] == 0:
                    ready.add(successor)
            running = compute_end = None

    for key in unused_prefetch:
        count('unused_at_end', key)
    return SimulationResult(events, now, peak, h2d_bytes, d2h_bytes, len(tasks), stats, voluntary_residency_ends=voluntary_ends,
                            spill_drops=spill_drops.marked if spill_drops is not None else set())
