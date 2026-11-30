import pytest

from nntile_sim.core import engine, ready_prefetch
from nntile_sim.core.validation import require_valid
from nntile_sim.model import Access, Task


def task(i, *accesses, duration=10, deps=None):
    return Task(str(i), 'task', None, tuple(Access(*a) for a in accesses),
                0, duration / 1e6, None, tuple(map(str, deps if deps is not None else
                                                   (i - 1,) if i > 0 else ())))


def run(tasks, capacity, prefetch):
    config = engine.Config(capacity, 1, 1, memory_policy=engine.MRS_DEMAND,
                           chunk_size_bytes=2, ready_prefetch=prefetch)
    result = engine.Simulator(tasks, config).run()
    require_valid(tasks, config, result)
    return result.events


@pytest.mark.parametrize('prefetch', [False, True])
def test_mrs_uses_the_ideal_compute_timeline_and_only_eligible_chunks(monkeypatch, prefetch):
    calls = []
    module = ready_prefetch if prefetch else engine
    original = module.select_victim

    def observe(candidates, deficit, deadline, h2d, d2h):
        candidates = {candidate.key: candidate for candidate in candidates}
        calls.append((candidates, deficit, deadline))
        return original(candidates.values(), deficit, deadline, h2d, d2h)

    monkeypatch.setattr(module, 'select_victim', observe)
    tasks = [task(0, ('a', 1, 'W'), ('pinned', 2, 'R')),
             task(1, ('b', 2, 'R')),
             task(2, ('d', 2, 'W'), ('pinned', 2, 'R')),
             task(3, ('a', 1, 'R')),
             task(4, ('b', 2, 'R'))]
    events = run(tasks, 6, prefetch)
    candidates, deficit, deadline = calls[0]
    assert set(candidates) == {('a', 0), ('b', 0)}
    assert (deficit, deadline) == (2, 20.0)
    a = candidates['a', 0]
    assert (a.reserved_bytes, a.payload_bytes, a.last_end_us, a.next_start_us) == (2, 1, 10., 30.)
    assert a.needs_writeback and a.needs_reload
    assert not candidates['b', 0].needs_writeback
    assert next(event.handle for event in events if event.action == 'DROP') == 'a:0'


@pytest.mark.parametrize('prefetch', [False, True])
def test_mrs_preserves_reactive_writeback_before_full_overwrite(monkeypatch, prefetch):
    calls = []
    module = ready_prefetch if prefetch else engine
    original = module.select_victim

    def observe(candidates, *args):
        candidates = list(candidates)
        calls.extend(candidates)
        return original(candidates, *args)

    monkeypatch.setattr(module, 'select_victim', observe)
    tasks = [task(0, ('a', 2, 'W')), task(1, ('b', 2, 'W')), task(2, ('a', 2, 'W'))]
    events = run(tasks, 2, prefetch)
    assert calls[0].key == ('a', 0)
    assert calls[0].needs_writeback and not calls[0].needs_reload
    assert [event.handle for event in events if event.lane == 'D2H'] == ['a:0']
    assert not any(event.lane == 'H2D' for event in events)


def test_mrs_prefetch_does_not_evict_in_flight_input():
    tasks = [task(0, ('old', 2, 'W'), duration=1),
             task(1, ('input', 2, 'R'), deps=()),
             task(2, ('next', 2, 'W'))]
    events = run(tasks, 4, True)
    first = next(event for event in events if event.job_id == '0')
    load = next(event for event in events if event.lane == 'H2D')
    consumer = next(event for event in events if event.job_id == '1')
    assert load.handle == 'input:0'
    assert load.start_us == first.start_us < first.end_us < load.end_us == consumer.start_us
    assert not any(event.handle == load.handle and event.action == 'DROP'
                   and event.start_us < consumer.end_us for event in events)


def test_mrs_scores_prefetched_chunk_without_a_compute_use_at_zero(monkeypatch):
    calls = []
    original = ready_prefetch.select_victim

    def observe(candidates, *args):
        candidates = list(candidates)
        calls.extend(candidates)
        return original(candidates, *args)

    monkeypatch.setattr(ready_prefetch, 'select_victim', observe)
    tasks = [task(0, ('a', 2, 'W')),
             task(1),
             task(2, ('a', 2, 'R'), ('c', 2, 'W')),
             task(3, ('far', 2, 'R'), deps=())]
    config = engine.Config(4, 1, 1, compute_order='custom', custom_order=('0', '1', '2', '3'),
                           memory_policy=engine.MRS_DEMAND, chunk_size_bytes=2, ready_prefetch=True)
    result = engine.Simulator(tasks, config).run()
    require_valid(tasks, config, result)
    assert calls[0].key == ('far', 0)
    assert (calls[0].last_end_us, calls[0].next_index) == (0., 3)
    assert not calls[0].needs_writeback and calls[0].needs_reload
    assert result.prefetch_stats['prefetch_evicted_unused_count'] == 1
