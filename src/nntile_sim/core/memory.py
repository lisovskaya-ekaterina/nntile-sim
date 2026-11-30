"""GPU memory diagnostics for schedules starting with an empty GPU."""
from itertools import groupby
from operator import itemgetter

from nntile_sim.chunks import split_into_chunks
from .engine import SimulationError


def memory_profile(tasks, config, result):
    """Return right-continuous steps [time_us, reserved_bytes, resident_bytes]."""
    sizes = {a.handle: a.size_bytes for task in tasks for a in task.accesses}
    keys = {}
    payload = {}
    widths = dict(config.chunk_sizes_by_handle or ())
    for handle, size in sizes.items():
        if config.chunk_size_bytes or widths:
            chunks = split_into_chunks(handle, size, widths.get(handle, config.chunk_size_bytes or size))
            keys[handle] = [f'{handle}:{c.index}' for c in chunks]
            payload.update((key, c.size_bytes) for key, c in zip(keys[handle], chunks))
        else:
            keys[handle] = [handle]
            payload[handle] = size

    jobs = {t.job_id: t for t in tasks}
    changes = []
    for event in result.events:
        if event.lane == 'Compute' or event.lane == 'H2D':
            # Completions from an earlier interval precede drops at the same time.
            phase = 0 if event.start_us < event.end_us else 1
            changes.append((event.end_us, phase, 'fill', event))
        if event.lane == 'H2D' or event.lane == 'Memory':
            changes.append((event.start_us, 1, 'reservation', event))

    resident = set()
    reserved_bytes = resident_bytes = 0
    previous = 0.0
    reserved_area = resident_area = 0.0
    peak_resident = 0
    points = [[0.0, 0, 0]]
    # Stable ordering preserves the simulator's reservation snapshots at ties.
    changes.sort(key=itemgetter(0, 1))
    for time, group in groupby(changes, key=itemgetter(0)):
        reserved_area += reserved_bytes * (time - previous)
        resident_area += resident_bytes * (time - previous)
        previous = time
        for _, _, action, event in group:
            if action == 'reservation':
                reserved_bytes = event.used_bytes_after
                if event.action == 'DROP' and event.handle in resident:
                    resident.remove(event.handle)
                    resident_bytes -= payload[event.handle]
            else:
                if event.lane == 'H2D':
                    filled = (event.handle,)
                else:
                    filled = (key for a in jobs[event.job_id].accesses if a.writes_value
                              for key in keys[a.handle])
                for key in filled:
                    if key not in resident:
                        resident.add(key)
                        resident_bytes += payload[key]
        if not 0 <= resident_bytes <= reserved_bytes <= config.capacity_bytes:
            raise SimulationError(f'GPU memory at {time} us: resident={resident_bytes}, '
                                  f'reserved={reserved_bytes}, capacity={config.capacity_bytes}')
        peak_resident = max(peak_resident, resident_bytes)
        if points[-1][1:] != [reserved_bytes, resident_bytes]:
            point = [time, reserved_bytes, resident_bytes]
            if points[-1][0] == time:
                points[-1] = point
            else:
                points.append(point)

    duration = result.makespan_us
    tail = duration - previous
    def summary(peak, area):
        mean = area / duration if duration else None
        return dict(peak_bytes=peak, mean_bytes=mean,
                    mean_pct=100 * mean / config.capacity_bytes if mean is not None else None)

    return dict(points=points, capacity_bytes=config.capacity_bytes, summary={
        'reserved': summary(result.peak_bytes, reserved_area + reserved_bytes * tail),
        'resident': summary(peak_resident, resident_area + resident_bytes * tail),
    })
