"""Measure H2D reloads of a version that previously left GPU memory."""
from collections import Counter

STAT_FIELDS = ('reload_count', 'reload_bytes', 'spill_reload_count', 'spill_reload_bytes')


def reload_activity(tasks, config, result):
    writes = {task.job_id: tuple(access.handle for access in task.accesses if access.writes_value)
              for task in tasks}
    sizes = {access.handle: access.size_bytes for task in tasks for access in task.accesses}
    widths = dict(config.chunk_sizes_by_handle or ())
    changes = []
    for event in result.events:
        if event.lane == 'Compute':
            changes.append((event.end_us, 0, event.job_id))
        elif event.action == 'DROP':
            changes.append((event.start_us, 1, event.handle))
        elif event.lane == 'H2D':
            changes.append((event.start_us, 2, event.handle))

    producer = {}
    evicted = {}
    drop_ordinals = Counter()
    counts = dict.fromkeys(STAT_FIELDS, 0)
    for _, phase, key in sorted(changes, key=lambda change: change[:2]):
        if phase == 0:
            producer.update(dict.fromkeys(writes[key], key))
            continue
        handle, _, index = key.rpartition(':')
        version = (key, producer.get(handle))
        if phase == 1:
            drop_ordinals[key] += 1
            evicted[version] = (key, drop_ordinals[key]) in result.spill_drops
        elif version in evicted:
            size = sizes[handle]
            width = widths.get(handle, config.chunk_size_bytes or size)
            payload = min(width, size - int(index) * width)
            counts['reload_count'] += 1
            counts['reload_bytes'] += payload
            if evicted.pop(version):
                counts['spill_reload_count'] += 1
                counts['spill_reload_bytes'] += payload
    return counts
