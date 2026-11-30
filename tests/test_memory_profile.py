import pytest

from nntile_sim.core.engine import Config, Event, SimulationError, SimulationResult
from nntile_sim.core.memory import memory_profile
from nntile_sim.model import Access, Task


def task(job, *accesses):
    return Task(job, job, None, tuple(Access(*a) for a in accesses), 0, 1, None, ())


def event(lane, action, key, start, end, reserved, job=None):
    return Event(lane, action, key, job, start, end, reserved)


def profile(tasks, events, end, capacity=300, chunk=None):
    cfg = Config(capacity, 1, 1, chunk_size_bytes=chunk)
    result = SimulationResult(events, end, max(e.used_bytes_after for e in events), 0, 0, 0)
    return memory_profile(tasks, cfg, result)


def test_early_reserve_three_loads_writeback_then_drop():
    handles = 'ABC'
    tasks = [task('1', *((h, 100, 'R') for h in handles))]
    events = [event('Memory', 'ALLOC', h, 0, 0, 100*(i+1)) for i,h in enumerate(handles)]
    events += [event('H2D', 'LOAD', h, i, i+1, 300) for i,h in enumerate(handles)]
    events += [event('D2H', 'UNLOAD', 'A', 4, 5, 300), event('Memory', 'DROP', 'A', 6, 6, 200)]
    data = profile(tasks, events, 6)
    assert data['points'] == [[0,300,0],[1,300,100],[2,300,200],[3,300,300],[6,200,200]]
    assert data['summary']['resident']['mean_bytes'] == 200
    assert data['summary']['reserved']['mean_pct'] == 100


def test_compute_write_only_then_rewrite_and_dirty_eviction_reload():
    tasks = [task('1', ('a', 50, 'W')), task('2', ('a', 50, 'RW'))]
    events = [event('Memory','ALLOC','a',0,0,50),
              event('Compute','write',None,0,2,50,'1'),
              event('Compute','rewrite',None,2,3,50,'2'),
              event('D2H','UNLOAD','a',3,5,0),  # demand policy records post-release bytes here
              event('Memory','DROP','a',5,5,0), event('H2D','LOAD','a',6,8,50)]
    data = profile(tasks, events, 10)
    assert data['points'] == [[0,50,0],[2,50,50],[5,0,0],[6,50,0],[8,50,50]]
    assert data['summary']['resident']['mean_bytes'] == 25


def test_clean_drop_and_unused_reservation():
    tasks = [task('1', ('a',8,'R'), ('b',8,'W'))]
    events = [event('H2D','LOAD','a',0,1,8), event('Memory','ALLOC','b',1,1,16),
              event('Memory','DROP','b',2,2,8), event('Memory','DROP','a',3,3,0)]
    assert profile(tasks,events,4)['points'] == [[0,8,0],[1,16,8],[2,8,8],[3,0,0]]


def test_partial_last_slot_and_simultaneous_reuse():
    tasks = [task('1', ('h',13,'W'))]
    events = [event('Memory','ALLOC','h:0',0,0,10),event('Memory','ALLOC','h:1',0,0,20),
              event('Compute','write',None,0,1,20,'1'),event('Memory','DROP','h:1',2,2,10),
              event('H2D','LOAD','h:1',2,3,20)]
    data = profile(tasks,events,4,capacity=20,chunk=10)
    assert data['points'] == [[0,20,0],[1,20,13],[2,20,10],[3,20,13]]
    assert data['summary']['resident']['peak_bytes'] == 13
    assert data['summary']['resident']['mean_pct'] == 45


@pytest.mark.parametrize('reserved,capacity', [(5,10),(11,10),(-1,10)])
def test_reject_invalid_memory(reserved,capacity):
    with pytest.raises(SimulationError, match='GPU memory'):
        profile([task('1', ('a',8,'R'))], [event('H2D','LOAD','a',0,1,reserved)], 2, capacity)


def test_zero_length_compute_then_drop_at_same_time():
    events = [event('Memory','ALLOC','a',0,0,8),event('Compute','write',None,0,0,8,'1'),
              event('Memory','DROP','a',0,0,0)]
    data = profile([task('1', ('a',8,'W'))], events, 0)
    assert data['points'] == [[0,0,0]]
    assert data['summary']['resident']['mean_bytes'] is None
