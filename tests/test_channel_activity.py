from nntile_sim.core.activity import channel_activity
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
