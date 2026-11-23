"""Compare full schedules when choosing which reservation to release first."""
from itertools import product

from .partial_prefetch import improve_prefetch
from .packing import event_order, pack

from .residency import plan
from .bounds import lower_bound_us
from .optimization import early_writes, schedule as schedule_v11


def prioritize_consumers(tasks, config, result):
    """Swap adjacent independent H2Ds if the second input is needed sooner."""
    operations = sorted(result.events, key=event_order)
    by_job = {task.job_id: task for task in tasks}
    next_use = {}
    consumers = {}
    for i in reversed(range(len(operations))):
        event = operations[i]
        if event.lane == "Compute":
            for access in by_job[event.job_id].accesses:
                next_use[access.handle] = i
        elif event.lane == "H2D":
            consumers[i] = next_use.get(event.handle.rsplit(":", 1)[0], float("inf"))

    widths = dict(config.chunk_sizes_by_handle or ())
    sizes = {a.handle: a.size_bytes for task in tasks for a in task.accesses}

    def reservation(handle):
        return widths.get(handle, config.chunk_size_bytes or sizes[handle])

    previous = None
    changed = False
    for i in sorted(consumers):
        if previous is not None and consumers[i] < consumers[previous]:
            first, second = operations[previous], operations[i]
            left, right = (e.handle.rsplit(":", 1)[0] for e in (first, second))
            # Equal reservations preserve the byte budget throughout the swap.
            # Neither chunk may cross any operation on its own residency.
            between = operations[previous + 1:i]
            blocked = False
            for event in between:
                if event.handle in (first.handle, second.handle):
                    blocked = True
                    break
                if event.lane == "Compute":
                    accesses = by_job[event.job_id].accesses
                    if any(access.handle in (left, right) for access in accesses):
                        blocked = True
                        break
            if not blocked and reservation(left) == reservation(right):
                operations[previous], operations[i] = second, first
                changed = True
                previous = None
                continue
        previous = i
    if changed:
        candidate = pack(tasks, config, operations)
        if candidate.makespan_us < result.makespan_us:
            return candidate
    return result


def schedule(tasks, config):
    best = schedule_v11(tasks, config)
    bound = lower_bound_us(tasks, config)
    for prefetch, spill in product((True, False), repeat=2):
        if best.makespan_us <= bound + 1e-6:
            break
        candidate = plan(tasks, config, demand_order=True, release_dead=True,
                         skip_overwritten=True, fastest_release=True,
                         prefetch_next=prefetch, spill_idle=spill)
        for result in (candidate, early_writes(tasks, config, candidate)):
            if result.makespan_us < best.makespan_us:
                best = result
    if best.makespan_us > bound + 1e-6:
        best = prioritize_consumers(tasks, config, best)
    while best.makespan_us > bound + 1e-6:
        candidate = improve_prefetch(tasks, config, best)
        if candidate.makespan_us >= best.makespan_us - 1e-6:
            break
        best = candidate
    return best
