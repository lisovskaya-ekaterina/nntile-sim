"""Independent transformations of a scheduled transfer stream."""
from collections import defaultdict

from .packing import event_order, pack


def early_writes(tasks, cfg, result):
    """Reorder D2H after its last writer/reservation, then rebuild all lane times."""
    jobs = {t.job_id: t for t in tasks}
    writer = {}
    reservation = {}
    moved = set()
    insert = defaultdict(list)
    for i, event in enumerate(result.events):
        if event.lane == 'Compute':
            for access in jobs[event.job_id].accesses:
                if access.writes_value:
                    writer[access.handle] = i
        elif event.action in ('LOAD', 'ALLOC'):
            reservation[event.handle] = i
        elif event.action == 'UNLOAD':
            h = event.handle.rsplit(':', 1)[0]
            anchor = max(writer.get(h, -1), reservation[event.handle])
            insert[anchor].append(event)
            moved.add(i)
    if not moved:
        return result
    stream = []
    for i, event in enumerate(result.events):
        if i not in moved:
            stream.append(event)
        stream.extend(insert.get(i, ()))
    return pack(tasks, cfg, stream)


def consumer_priority_candidate(tasks, config, result):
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
    return pack(tasks, config, operations) if changed else result


def prioritize_consumers(tasks, config, result):
    """Keep the H2D swap only when it strictly improves makespan."""
    candidate = consumer_priority_candidate(tasks, config, result)
    return candidate if candidate.makespan_us < result.makespan_us else result
