"""Plan residency at transfer deadlines on the ideal fixed-order Compute timeline."""
from bisect import bisect_right
from collections import defaultdict
from math import inf

from ...chunks import split_into_chunks
from ..engine import Event, SimulationError, order_tasks
from .h2d_requests import backward_from_consumers, consumer_order, order_consumer_admissions
from .mrs import EXPECTED_RELEASE, Candidate, select_victim
from .packing import pack_plan
from .residency_admission import admit_next_inputs
from .residency_end import ResidencyEnd
from .residency_writeback import needs_writeback
from .victim_ranking import historical_rank


def schedule(tasks, config):
    return plan(tasks, config)


def plan(tasks, config, *, execute=None, **options):
    """Build and execute a logical plan using the supplied executor."""
    ordered, operations, accesses, info = build_plan(tasks, config, **options)
    executor = pack_plan if execute is None else execute
    return executor(ordered, config, operations, accesses, info)


def build_plan(tasks, config, *, prefer_clean=False, reverse_loads=False, skip_overwritten=False,
               demand_order=False, large_first=False, prefetch_next=False, sort_demand_admissions=True,
               victim_policy=None, residency_end=ResidencyEnd(), on_eviction=None, on_drop=None):
    """Return ordered tasks, logical operations, access modes and chunk metadata."""
    if config.chunk_allocation != "fixed-slot":
        raise SimulationError("V6 requires fixed-slot allocation")
    tasks = order_tasks(tasks, config.compute_order, config.custom_order)
    chunks = {}
    overrides = dict(config.chunk_sizes_by_handle or ())
    handle_sizes = {}
    occurrences = defaultdict(list)
    accesses = []
    starts = []
    clock = 0.0
    for i, task in enumerate(tasks):
        modes = {}
        for access in task.accesses:
            h = access.handle
            if handle_sizes.setdefault(h, access.size_bytes) != access.size_bytes:
                raise SimulationError(f"Inconsistent size for {h}")
            if h not in chunks:
                width = overrides.get(h, config.chunk_size_bytes or access.size_bytes)
                chunks[h] = split_into_chunks(h, access.size_bytes, width)
            for chunk in chunks[h]:
                key = chunk.key
                if key not in modes:
                    occurrences[key].append(i)
                reads, writes = modes.get(key, (False, False))
                modes[key] = reads or access.reads_previous_value, writes or access.writes_value
        starts.append(clock)
        clock += task.duration_us
        accesses.append(modes)

    if overrides.keys() - chunks.keys():
        raise SimulationError("Chunk size override for unknown handle")
    info = {c.key: c for group in chunks.values() for c in group}
    if demand_order:
        requests = consumer_order(starts)
    else:
        requests = backward_from_consumers(starts, accesses, info, config.h2d_bytes_per_us,
                                           reverse_loads=reverse_loads, large_first=large_first)

    gpu = set()
    dirty = set()
    last_end = defaultdict(float)
    last_used = defaultdict(lambda: -1)
    next_index = {k: uses[0] for k, uses in occurrences.items()}
    operations = []
    track_last_use = victim_policy == "lru" or (victim_policy is not None and on_eviction is not None)
    used = 0

    def emit(key, lane, action, duration=0.0):
        operations.append(Event(lane, action, f'{key[0]}:{key[1]}', None, 0.0, duration, 0))

    def save_version(key):
        nxt = next_index[key]
        modified = key in dirty
        next_reads = modified and skip_overwritten and nxt != inf and accesses[nxt][key][0]
        return needs_writeback(modified, nxt != inf, next_reads, skip_overwritten=skip_overwritten)

    def end_residency(key, reason=None):
        nonlocal used
        if save_version(key):
            emit(key, 'D2H', 'UNLOAD', info[key].size_bytes / config.d2h_bytes_per_us)
        emit(key, 'Memory', 'DROP')
        if on_drop is not None:
            on_drop(f'{key[0]}:{key[1]}', reason)
        gpu.remove(key)
        dirty.discard(key)
        used -= info[key].reserved_bytes

    def describe_candidate(key):
        nxt = next_index[key]
        return Candidate(key, info[key].reserved_bytes, info[key].size_bytes, last_end[key],
                         save_version(key), nxt, starts[nxt] if nxt != inf else inf,
                         nxt != inf and accesses[nxt][key][0])

    def acquire(key, reads, deadline, protected, job_id):
        nonlocal used
        if key in gpu:
            return
        while used + info[key].reserved_bytes > config.capacity_bytes:
            deficit = used + info[key].reserved_bytes - config.capacity_bytes
            if victim_policy == "lru":
                victim = min(gpu.difference(protected),
                             key=lambda k: (last_used[k], info[k].size_bytes, k), default=None)
            elif victim_policy == "belady":
                victim = max(gpu.difference(protected),
                             key=lambda k: (next_index[k], -info[k].size_bytes, k), default=None)
            elif victim_policy == EXPECTED_RELEASE:
                victim = select_victim((describe_candidate(k) for k in gpu if k not in protected),
                                       deficit, deadline, config.h2d_bytes_per_us, config.d2h_bytes_per_us)
            else:
                def rank(k):
                    return historical_rank(k, last_end[k], info[k].size_bytes, save_version(k),
                                           next_index[k], deadline, config.d2h_bytes_per_us,
                                           prefer_clean=prefer_clean)

                victim = max((k for k in gpu if k not in protected), key=rank, default=None)
            if victim is None:
                raise SimulationError("Task working set exceeds capacity")
            if on_eviction is not None:
                on_eviction(job_id, key, deficit, deadline, describe_candidate(victim),
                            victim in dirty, last_used[victim])
            end_residency(victim)
        if reads:
            emit(key, 'H2D', 'LOAD', info[key].size_bytes / config.h2d_bytes_per_us)
        else:
            emit(key, 'Memory', 'ALLOC')
        gpu.add(key)
        used += info[key].reserved_bytes

    for deadline, _, i, requested in requests:
        if requested is not None:
            # An intervening writer must produce the version first.
            if next_index[requested] == i:
                acquire(requested, True, deadline, (), tasks[i].job_id)
            continue
        modes = accesses[i]
        protected = modes
        if prefetch_next and i + 1 < len(tasks):
            protected = admit_next_inputs(
                modes, accesses[i+1], info, config.capacity_bytes,
                lambda key, pinned: acquire(key, True, deadline, pinned, tasks[i].job_id),
            )
        admissions = modes.items()
        if demand_order and sort_demand_admissions:
            admissions = order_consumer_admissions(modes, info, large_first=large_first)
        for key, (reads, _) in admissions:
            acquire(key, reads, deadline, protected, tasks[i].job_id)
        task = tasks[i]
        operations.append(Event('Compute', task.name, None, task.job_id, 0, task.duration_us, 0))
        # Use the same pressure snapshot for all chunks finished by this Compute.
        pressure = False
        if residency_end.spill_idle and residency_end.require_next_pressure and i + 1 < len(tasks):
            missing = accesses[i+1].keys() - gpu
            pressure = used + sum(info[k].reserved_bytes for k in missing) > config.capacity_bytes
        finished = modes.items()
        if residency_end.smallest_first:
            finished = sorted(finished, key=lambda pair: info[pair[0]].size_bytes)
        for key, (_, writes) in finished:
            if writes:
                dirty.add(key)
            last_end[key] = deadline + task.duration_us
            if track_last_use:
                last_used[key] = i
            uses = occurrences[key]
            pos = bisect_right(uses, i)
            nxt = uses[pos] if pos < len(uses) else inf
            next_index[key] = nxt
            if residency_end.release_dead:
                reason = residency_end.reason(
                    job_id=task.job_id, handle=key[0], task_index=i, next_index=nxt,
                    next_reads=nxt != inf and accesses[nxt][key][0], next_pressure=pressure)
                if reason is not None:
                    end_residency(key, reason)
    return tasks, operations, accesses, info
