from math import inf

import pytest

from nntile_sim.core.scheduling.mrs import Candidate, score, select_victim


def candidate(key=('a', 0), reserved=8, payload=3, last_end=10, writeback=True,
              next_index=7, next_start=30, reload=True):
    return Candidate(key, reserved, payload, last_end, writeback, next_index, next_start, reload)


def test_score_uses_slot_for_capacity_and_payload_for_transfer_times():
    assert score(candidate(), 8, 20, 1.5, 3) == (True, -11, 8, 7, ('a', 0))
    assert score(candidate(reserved=7), 8, 20, 1.5, 3) == (False, -11, 8, 7, ('a', 0))
    assert score(candidate(reload=False), 8, 20, 1.5, 3) == (True, -11, 10, 7, ('a', 0))
    dead = candidate(writeback=False, next_index=inf, next_start=inf, reload=False)
    assert score(dead, 8, 20, 1.5, 3) == (True, -10, inf, inf, ('a', 0))


@pytest.mark.parametrize('left,right,winner', [
    (candidate(reserved=7, last_end=1), candidate(('b', 0)), ('b', 0)),
    (candidate(last_end=1, next_index=1), candidate(('b', 0)), ('a', 0)),
    (candidate(writeback=False, next_start=20), candidate(('b', 0), last_end=9), ('b', 0)),
    (candidate(next_index=3), candidate(('b', 0), next_index=2), ('a', 0)),
    (candidate(), candidate(('b', 0)), ('b', 0)),
    (candidate(), candidate(('a', 1)), ('a', 1)),
])
def test_selection_uses_lexicographic_order_even_when_candidate_order_changes(left, right, winner):
    assert select_victim(iter([left, right]), 8, 20, 1.5, 3) == winner
    assert select_victim(iter([right, left]), 8, 20, 1.5, 3) == winner


def test_selection_has_no_victim_when_no_candidate_is_eligible():
    assert select_victim(iter(()), 8, 20, 1.5, 3) is None


def test_study_distinguishes_capacity_wait_from_h2d_contention(monkeypatch):
    from pathlib import Path
    from types import SimpleNamespace

    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / 'scripts'))
    from study_mrs import CAPACITY, diagnose

    slot = 8
    full = CAPACITY
    info = {key: SimpleNamespace(reserved_bytes=slot, size_bytes=4, handle=key)
            for key in ('a', 'b', 'c')}
    required = {'1': {'a'}, '2': {'a'}}
    written = {'1': {'a'}, '2': set()}

    def event(lane, action, key, start, end, used, job=''):
        return dict(lane=lane, action=action, handle=key, job_id=job,
                    start_us=start, end_us=end, used_bytes_after=used)

    events = [
        event('Memory', 'ALLOC', 'a', 0, 0, full-slot),
        event('H2D', 'LOAD', 'b', 0, 2, full),
        event('Compute', 'op', '', 0, 1, full, '1'),
        event('Memory', 'DROP', 'a', 3, 3, full-slot),
        event('H2D', 'LOAD', 'a', 3, 4, full),
        event('Compute', 'op', '', 4, 5, full, '2'),
    ]
    assert diagnose(events, info, required, written) == {
        'reload_count': 1, 'reload_bytes': 4, 'compute_idle_capacity_blocked_us': 1.0,
    }
