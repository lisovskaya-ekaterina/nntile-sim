"""Lower bounds and immediate blockers at Compute starts."""
from collections import defaultdict
from dataclasses import dataclass
from math import ulp

from ..engine import order_tasks


BOUND_TOLERANCE_US = 1e-6


def bound_tolerance_us(makespan_us, bound_us, minimum_us=BOUND_TOLERANCE_US):
    return max(minimum_us, 4 * max(ulp(makespan_us), ulp(bound_us)))


def bound_status(makespan_us, bound_us, *, tolerance_us=BOUND_TOLERANCE_US):
    """Classify a signed gap with the historical tolerance and a rounding floor."""
    gap = makespan_us - bound_us
    tolerance = bound_tolerance_us(makespan_us, bound_us, tolerance_us)
    if gap < -tolerance:
        return 'violated'
    if gap > tolerance:
        return 'not-reached'
    return 'reached'


def window_bound(ordered, cfg, reserved):
    """Combine disjoint intervals where compulsory reads cannot fit under Compute."""
    count = len(ordered)
    idle = [0.0] * (count + 1)
    inputs = [{a.handle: a.size_bytes for a in t.accesses if a.reads_previous_value}
              for t in ordered]
    handles = [{a.handle for a in t.accesses} for t in ordered]
    payloads = {a.handle: a.size_bytes for t in ordered for a in t.accesses}
    widths = dict(cfg.chunk_sizes_by_handle or ())
    widths_used = {widths.get(h, cfg.chunk_size_bytes or size) for h, size in payloads.items()}
    shared_width = next(iter(widths_used)) if len(widths_used) == 1 and cfg.chunk_allocation == 'fixed-slot' else None
    for i, pinned in enumerate(handles):
        if i:
            idle[i] = max(idle[i], idle[i - 1])
        free = max(0, cfg.capacity_bytes - sum(reserved[h] for h in pinned))
        seen = pinned.copy()
        volume = full_slots = 0
        tails = []
        compute = 0.0
        # Short windows bound runtime. Omitted windows only weaken the estimate.
        for j in range(i + 1, min(count, i + 9)):
            for h in inputs[j].keys() - seen:
                size = inputs[j][h]
                volume += size
                if shared_width:
                    whole, tail = divmod(size, shared_width)
                    full_slots += whole
                    if tail:
                        tails.append(tail)
            seen.update(handles[j])
            preload = free
            if shared_width:
                slots = free // shared_width
                kept = min(slots, full_slots)
                preload = kept * shared_width + sum(sorted(tails, reverse=True)[:slots - kept])
            compulsory = max(0, volume - preload) / cfg.h2d_bytes_per_us
            idle[j] = max(idle[j], idle[i] + compulsory - compute)
            compute += ordered[j].duration_us
    return sum(t.duration_us for t in ordered) + max(idle)


@dataclass(frozen=True)
class LowerBound:
    compute_bound_us: float
    phase_bound_us: float
    window_bound_us: float
    lower_bound_us: float
    active_bound: str


def lower_bound_details(tasks, config):
    """Return all components of the existing fixed-Compute-order lower bound."""
    ordered = order_tasks(tasks, config.compute_order, config.custom_order)
    # Track the last reader of each written version. For RW, the read
    # consumes the old version and the write publishes a new one at completion.
    writer = {}
    last_reader = {}
    for i, task in enumerate(ordered):
        for access in task.accesses:
            if access.reads_previous_value and access.handle in writer:
                last_reader[writer[access.handle], access.handle] = i
        for access in task.accesses:
            if access.writes_value:
                writer[access.handle] = i

    widths = dict(config.chunk_sizes_by_handle or ())
    reserved = {}
    seen = set()
    writes = {}
    phase_start = finish = 0.0
    incoming = 0
    for i, task in enumerate(ordered):
        handles = {a.handle for a in task.accesses}
        for access in task.accesses:
            h = access.handle
            if h not in reserved:
                size = access.size_bytes
                width = widths.get(h, config.chunk_size_bytes or size)
                reserved[h] = (((size + width - 1) // width) * width
                               if config.chunk_allocation == 'fixed-slot' else size)
            if access.reads_previous_value and h not in seen:
                incoming += access.size_bytes
                seen.add(h)
        seen.update(handles)
        start = max(finish, phase_start + incoming / config.h2d_bytes_per_us)
        full = sum(reserved[h] for h in handles) == config.capacity_bytes
        if full:
            # Every other handle must leave GPU before this task starts.
            # Charge only versions written in this phase and read after the cut.
            volume = 0
            earliest = None
            for h, (written, released, size) in writes.items():
                if h not in handles and last_reader.get((written, h), -1) > i:
                    volume += size
                    earliest = released if earliest is None else min(earliest, released)
            if earliest is not None:
                start = max(start, earliest + volume / config.d2h_bytes_per_us)

        finish = start + task.duration_us
        if full:
            # No outside handle can be prefetched across this Compute.
            phase_start = finish
            incoming = 0
            seen = handles
            writes.clear()
        for access in task.accesses:
            if access.writes_value:
                writes[access.handle] = (i, finish, access.size_bytes)
    compute = sum(t.duration_us for t in ordered)
    window = window_bound(ordered, config, reserved)
    bound = max(finish, window)
    active = 'compute' if compute == bound else 'phase' if finish == bound else 'window'
    return LowerBound(compute, finish, window, bound, active)


def lower_bound_us(tasks, config):
    return lower_bound_details(tasks, config).lower_bound_us


def bound_metrics(bounds, makespan_us):
    """Measure distance to the bound for a validated, fixed-order schedule."""
    bound = bounds.lower_bound_us
    gap = makespan_us - bound
    status = bound_status(makespan_us, bound)
    if status == 'violated':
        return dict(bound_gap_us=gap, bound_status=status, optimality_gap_pct=None,
                    unavoidable_idle_lb_us=None, idle_gap_pct=None)

    idle = makespan_us - bounds.compute_bound_us
    # A negative gap that fits the tolerance is rounding noise in derived
    # ratios. Keep the original signed difference in bound_gap_us.
    remainder = max(0.0, gap)
    return dict(bound_gap_us=gap, bound_status=status,
                optimality_gap_pct=100 * (remainder / bound) if bound > 0 else None,
                unavoidable_idle_lb_us=bound - bounds.compute_bound_us,
                idle_gap_pct=100 * (remainder / idle) if idle > 0 else None)


def compute_gaps(tasks, result):
    by_job = {t.job_id: t for t in tasks}
    # Index actual completion times. ALLOC is instantaneous, LOAD and UNLOAD
    # become usable at completion. Look up only chunks of the waiting job.
    completions = defaultdict(list)
    for e in result.events:
        if e.action in ('ALLOC', 'LOAD', 'UNLOAD'):
            completions[e.handle.rsplit(':', 1)[0], e.end_us].append((e.action, e.handle))
    previous = 0.0
    for e in result.events:
        if e.lane == 'Compute':
            if e.start_us > previous + 1e-6:
                handles = {a.handle for a in by_job[e.job_id].accesses}
                blockers = [item for h in sorted(handles)
                            for item in completions.get((h, e.start_us), ())]
                yield e.job_id, e.start_us - previous, blockers
            previous = e.end_us
