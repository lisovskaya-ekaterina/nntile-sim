from dataclasses import replace

import pytest

from nntile_sim.core.engine import Config, Event
from nntile_sim.core.scheduling.lrp import schedule
from nntile_sim.core.scheduling.lrp_sorting import sort_transfers
from nntile_sim.core.scheduling.packing import pack
from nntile_sim.core.validation import require_valid
from nntile_sim.model import Access, Task


def task(index, *accesses, duration=1, deps=()):
    return Task(str(index), str(index), None, tuple(Access(*a) for a in accesses),
                0, duration / 1e6, None, tuple(map(str, deps)))


@pytest.mark.parametrize('victim', ['lru', 'belady'])
@pytest.mark.parametrize('ready_prefetch', [False, True])
def test_fixed_residency_and_d2h_reordering(victim, ready_prefetch):
    tasks = [task(1, ('c', 2, 'W'), ('b', 2, 'W'), ('a', 2, 'W')),
             task(2, ('b', 2, 'R'), duration=5),
             task(3, ('b', 2, 'R')),
             task(4, ('d', 2, 'W'), ('e', 2, 'W'), ('f', 2, 'W')),
             task(5, ('a', 2, 'R'), ('b', 2, 'R'), ('c', 2, 'R'))]
    cfg = Config(6, 1, 1, chunk_size_bytes=2)
    off = schedule(tasks, cfg, victim, ready_prefetch, sorting=False)
    on = schedule(tasks, cfg, victim, ready_prefetch, sorting=True)
    require_valid(tasks, cfg, off)
    require_valid(tasks, cfg, on)
    assert off.sorting_passes == ()
    assert [e.handle for e in off.events if e.lane == 'D2H'] == ['a:0', 'b:0', 'c:0']
    if victim == 'lru':
        assert on.sorting_passes == ('advance_writebacks',)
        assert on.makespan_us < off.makespan_us
        assert [e.handle for e in on.events if e.lane == 'D2H'] == ['a:0', 'c:0', 'b:0']
    else:
        assert on == off
    assert [e.handle for e in off.events if e.action == 'DROP'] == [
        e.handle for e in on.events if e.action == 'DROP']
    assert (off.h2d_bytes, off.d2h_bytes) == (on.h2d_bytes, on.d2h_bytes)


def test_consumer_sorting_is_allowed_only_after_prefetch_dependencies():
    tasks = [task(1), task(2, ('near', 2, 'R')), task(3, ('far', 2, 'R'))]
    cfg = Config(4, 1, 1, chunk_size_bytes=2)
    operations = [
        Event('Compute', '1', None, '1', 0, 1, 0),
        Event('H2D', 'LOAD', 'far:0', None, 0, 2, 0),
        Event('H2D', 'LOAD', 'near:0', None, 0, 2, 0),
        Event('Compute', '2', None, '2', 0, 1, 0),
        Event('Compute', '3', None, '3', 0, 1, 0),
    ]
    off = pack(tasks, cfg, operations)
    on = sort_transfers(tasks, cfg, off, ready_prefetch=True)
    require_valid(tasks, cfg, on)
    assert on.sorting_passes == ('prioritize_consumers',)
    assert on.makespan_us < off.makespan_us
    assert [e.handle for e in on.events if e.lane == 'H2D'] == ['near:0', 'far:0']

    tasks[1] = replace(tasks[1], depends_on=('1',))
    require_valid(tasks, cfg, off)
    assert sort_transfers(tasks, cfg, off, ready_prefetch=True) is off
    assert sort_transfers(tasks, cfg, off, ready_prefetch=False).makespan_us < off.makespan_us
