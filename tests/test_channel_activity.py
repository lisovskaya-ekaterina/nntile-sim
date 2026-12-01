import pytest

from nntile_sim.core.activity import COMPUTE_IDLE_FIELDS, channel_activity
from nntile_sim.core.engine import Event


def event(lane, start, end):
    return Event(lane, '', None, None, start, end, 0)


def test_exclusive_states_include_edges_and_ignore_duplicate_coverage():
    events = [event('Compute', 2, 6), event('Compute', 5, 8),
              event('H2D', 4, 10), event('D2H', 5, 7), event('D2H', 9, 12),
              event('Memory', 0, 13), event('Compute', 10, 10)]
    stats = channel_activity(reversed(events), 13)
    assert stats['state_us'] == {
        'idle': 3, 'compute_only': 2, 'h2d_only': 1, 'd2h_only': 2,
        'compute_h2d_only': 2, 'compute_d2h_only': 0, 'h2d_d2h_only': 1,
        'all_three': 2,
    }
    assert stats['busy_us'] == {'Compute': 6, 'H2D': 6, 'D2H': 5}
    assert stats['internal_idle_us']['D2H'] == 2


def test_adjacent_events_clipped_at_makespan():
    stats = channel_activity([event('Compute', -2, 1), event('D2H', 1, 4)], 3)
    assert stats['state_us']['compute_only'] == 1
    assert stats['state_us']['d2h_only'] == 2
    assert sum(stats['state_us'].values()) == 3
    assert channel_activity([], 8)['state_us']['idle'] == 8
    assert not any(channel_activity([], 0)['state_us'].values())


@pytest.mark.parametrize(('events', 'makespan', 'expected'), [
    ([event('Compute', 2, 4), event('Compute', 7, 9), event('D2H', 3, 10)], 12, (8, 2, 3, 3)),
    ([event('H2D', 1, 7)], 8, (8, 8, 0, 0)),
    ([event('Compute', 0, 4)], 0, (0, 0, 0, 0)),
    ([event('Compute', 0, 4), event('Compute', 4, 8)], 8, (0, 0, 0, 0)),
])
def test_compute_idle_partition(events, makespan, expected):
    activity = channel_activity(reversed(events), makespan)
    total, startup, internal, tail = (activity[key] for key in COMPUTE_IDLE_FIELDS)
    assert (total, startup, internal, tail) == expected
    assert startup + internal + tail == total
    assert total == makespan - activity['busy_us']['Compute']
    assert internal == activity['internal_idle_us']['Compute']


def test_tiny_internal_gap_after_long_startup():
    start = 1e12
    activity = channel_activity([event('Compute', start, start + 1),
                                 event('Compute', start + 1.001, start + 2)], start + 3)
    expected_gap = (start + 1.001) - (start + 1)
    assert activity['compute_internal_idle_us'] == expected_gap
    components = (activity[key] for key in COMPUTE_IDLE_FIELDS[1:])
    assert sum(components) == pytest.approx(activity['compute_idle_us'], rel=0, abs=.0005)
