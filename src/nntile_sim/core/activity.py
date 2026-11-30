"""Wall-clock occupation of the three independent execution lanes."""
from collections.abc import Iterable

from .engine import Event

LANES = {'Compute': 1, 'H2D': 2, 'D2H': 4}
# Index is the bit mask of lanes active throughout an interval.
OVERLAPS = ('compute_h2d', 'compute_d2h', 'h2d_d2h', 'all_three')
STATES = ('idle', 'compute_only', 'h2d_only', 'compute_h2d_only',
          'd2h_only', 'compute_d2h_only', 'h2d_d2h_only', 'all_three')


def channel_activity(events: Iterable[Event], makespan_us: float) -> dict:
    """Partition [0, makespan_us) at event boundaries, including both idle ends."""
    points = []
    first = dict.fromkeys(LANES, makespan_us)
    last = dict.fromkeys(LANES, 0.0)
    for event in events:
        lane = event.lane
        start = max(0.0, event.start_us)
        end = min(makespan_us, event.end_us)
        if lane not in LANES or end <= start:
            continue
        first[lane] = min(first[lane], start)
        last[lane] = max(last[lane], end)
        points.extend(((start, lane, 1), (end, lane, -1)))

    spans = [0.0] * len(STATES)
    active = dict.fromkeys(LANES, 0)
    mask = 0
    previous = 0.0
    for time, lane, delta in sorted(points):
        spans[mask] += time - previous
        active[lane] += delta
        if active[lane]:
            mask |= LANES[lane]
        else:
            mask &= ~LANES[lane]
        previous = time
    spans[0] += makespan_us - previous

    busy = {lane: sum(t for m, t in enumerate(spans) if m & bit)
            for lane, bit in LANES.items()}
    return {
        'state_us': dict(zip(STATES, spans)),
        'busy_us': busy,
        'overlap_us': dict(zip(OVERLAPS, (
            spans[3] + spans[7], spans[5] + spans[7], spans[6] + spans[7], spans[7]
        ))),
        'internal_idle_us': {lane: max(0.0, last[lane] - first[lane] - busy[lane])
                             for lane in LANES},
    }
