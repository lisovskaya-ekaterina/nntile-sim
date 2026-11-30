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
        inputs = list(accesses[index].items())
        if large_first:
            inputs.sort(key=lambda item: -chunks[item[0]].size_bytes)
        if not reverse_loads:
            inputs.reverse()
        for key, (reads, _) in inputs:
            if reads:
                lane_start = min(lane_start, starts[index]) - chunks[key].size_bytes / bytes_per_us
                requests.append((lane_start, 0, index, key))
    return sorted(requests)
