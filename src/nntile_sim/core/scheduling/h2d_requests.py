"""Order residency requests on the ideal Compute timeline."""
from math import inf


def consumer_order(starts):
    """Request each task's working set at its ideal Compute start."""
    return sorted((start, 1, index, None) for index, start in enumerate(starts))


def backward_from_consumers(starts, accesses, chunks, bytes_per_us, *,
                            reverse_loads=False, large_first=False):
    """Merge ideal Compute markers with tentative H2D requests.

    A request is (target time, priority, consumer index, chunk key).
    A marker has no chunk key and requests the consumer's full working set.
    The residency planner checks whether each tentative request is still needed.
    """
    requests = consumer_order(starts)
    lane_start = inf
    for index in reversed(range(len(starts))):
        inputs = order_backward_inputs(accesses[index], chunks, reverse_loads=reverse_loads,
                                       large_first=large_first)
        for key, (reads, _) in inputs:
            if reads:
                lane_start = min(lane_start, starts[index]) - chunks[key].size_bytes / bytes_per_us
                requests.append((lane_start, 0, index, key))
    return sorted(requests)


def order_backward_inputs(accesses, chunks, *, reverse_loads=False, large_first=False):
    """Return access entries in the order visited by the backward pass."""
    inputs = list(accesses.items())
    if large_first:
        inputs.sort(key=lambda item: -chunks[item[0]].size_bytes)
    if not reverse_loads:
        inputs.reverse()
    return inputs


def order_consumer_admissions(accesses, chunks, *, large_first=False):
    """Admit reads before allocations, optionally by decreasing payload size."""
    return sorted(accesses.items(), key=lambda item: (
        not item[1][0], -chunks[item[0]].size_bytes if large_first else 0
    ))
