from dataclasses import replace

import pytest

from nntile_sim.core.engine import Config, Simulator
from nntile_sim.core.memory import memory_profile
from nntile_sim.model import Access, Task


def task(i, *accesses, duration=10, deps=()):
    return Task(str(i), str(i), None, tuple(Access(*a) for a in accesses),
                0, duration / 1e6, None, tuple(map(str, deps)))


@pytest.fixture(params=['lru-demand', 'belady-demand'])
def simulate(request):
    def run(tasks, capacity=64, h2d=1, d2h=1, **options):
        cfg = Config(capacity, h2d, d2h, memory_policy=request.param, ready_prefetch=True, **options)
        result = Simulator(tasks, cfg).run()
        points = memory_profile(tasks, cfg, result)['points']
        assert all(0 <= resident <= reserved <= capacity for _, reserved, resident in points)
        assert result.completed_jobs == len(tasks)
        return result
    return run


def starts(result, lane):
    return [e for e in result.events if e.lane == lane]


def test_only_open_tasks_prefetch_shared_input_once(simulate):
    tasks = [task(1, duration=12), task(2, ('a', 2, 'R'), deps=(1,)),
             task(3, ('b', 3, 'R')), task(4, ('b', 3, 'R'))]
    result = simulate(tasks)
    c1, c2, *_ = starts(result, 'Compute')
    loads = starts(result, 'H2D')
    assert [event.handle for event in loads] == ['b', 'a']
    assert c1.start_us <= loads[0].start_us < c1.end_us
    assert loads[1].start_us == c1.end_us and loads[1].end_us == c2.start_us
    assert result.prefetch_stats['prefetch_loaded_count'] == 1
    assert result.prefetch_stats['prefetch_used_bytes'] == 3


def test_opens_after_all_dependencies(simulate):
    tasks = [task(1), task(2), task(3, duration=20), task(4, ('x', 1, 'R'), deps=(1, 2))]
    result = simulate(tasks)
    _, c2, c3, _ = starts(result, 'Compute')
    [load] = starts(result, 'H2D')
    assert load.start_us == c2.end_us == c3.start_us
    assert load.end_us < c3.end_us


@pytest.mark.parametrize('capacity,far_size', [(16, 6), (10, 3)])
def test_far_h2d_keeps_time_and_reserved_budget_for_head(simulate, capacity, far_size):
    tasks = [task(1, duration=5), task(2, ('head', 8, 'R'), deps=(1,)),
             task(3, ('far', far_size, 'R'))]
    result = simulate(tasks, capacity=capacity)
    c1, c2, *_ = starts(result, 'Compute')
    [head, *_] = starts(result, 'H2D')
    assert head.handle == 'head'
    assert head.start_us == c1.end_us and head.end_us == c2.start_us


def test_no_stale_cpu_copy_after_a_gpu_write(simulate):
    tasks = [task(1, duration=10), task(2, ('a', 4, 'RW'), deps=(1,)),
             task(3, ('a', 4, 'R'))]
    result = simulate(tasks)
    [load] = starts(result, 'H2D')
    _, c2, c3 = starts(result, 'Compute')
    assert load.end_us == c2.start_us
    assert c2.end_us == c3.start_us
    assert result.prefetch_stats['prefetch_loaded_count'] == 0


def test_prefetch_never_evicts_and_keeps_running_inputs(simulate):
    tasks = [task(1, ('a', 8, 'W')), task(2, ('a', 8, 'R'), deps=(1,)),
             task(3, ('b', 8, 'R')), task(4, ('a', 8, 'R'), deps=(3,))]
    result = simulate(tasks, capacity=8)
    _, c2, c3, _ = starts(result, 'Compute')
    [first_d2h] = starts(result, 'D2H')
    assert first_d2h.start_us == c2.end_us
    assert not any(e.action == 'DROP' and e.start_us < c2.end_us for e in result.events)
    assert c3.start_us > first_d2h.end_us
    assert result.prefetch_stats['prefetch_loaded_count'] == 0


def test_reactive_victim_follows_policy():
    tasks = [task(1, ('a', 4, 'R')), task(2, ('b', 4, 'R')),
             task(3, ('c', 4, 'R'), deps=(2,)), task(4, ('a', 4, 'R'), deps=(3,)),
             task(5, ('b', 4, 'R'), deps=(4,))]
    for policy, expected in [('lru-demand', 'a'), ('belady-demand', 'b')]:
        result = Simulator(tasks, Config(8, 1, 1, memory_policy=policy, ready_prefetch=True)).run()
        assert next(e.handle for e in result.events if e.action == 'DROP') == expected


def test_h2d_can_run_during_reactive_writeback_and_task_waits(simulate):
    tasks = [task(1, ('old', 8, 'W')), task(2, ('slot', 8, 'W'), ('input', 2, 'R'), deps=(1,)),
             task(3, ('old', 8, 'R'), deps=(2,))]
    result = simulate(tasks, capacity=10)
    [writeback] = starts(result, 'D2H')
    input_load, reload = starts(result, 'H2D')
    _, c2, _ = starts(result, 'Compute')
    assert input_load.start_us == writeback.start_us < input_load.end_us < writeback.end_us
    assert c2.start_us == writeback.end_us and reload.start_us >= c2.end_us


def test_chunked_exact_size_uses_payload_and_no_repeat(simulate):
    tasks = [task(1), task(2, ('a', 5, 'R')), task(3, ('a', 5, 'R'))]
    result = simulate(tasks, capacity=5, chunk_size_bytes=3, chunk_allocation='exact-size')
    assert [e.handle for e in starts(result, 'H2D')] == ['a:0', 'a:1']
    assert result.peak_bytes == result.h2d_bytes == 5
    assert result.prefetch_stats['prefetch_used_count'] == 2


def test_off_preserves_demand_engine_and_old_depth_is_usable():
    tasks = [task(1), task(2, ('a', 1, 'R'))]
    for policy in ('lru-demand', 'belady-demand'):
        cfg = Config(10, 1, 1, memory_policy=policy)
        baseline = Simulator(tasks, cfg)._run_demand(policy)
        assert Simulator(tasks, replace(cfg, ready_prefetch=False)).run() == baseline
        assert Simulator(tasks, replace(cfg, prefetch_depth=1)).run().completed_jobs == 2


def test_prefetch_eviction_and_reload_are_counted():
    tasks = [task(1, duration=10), task(2, ('a', 2, 'R'), deps=(1,)),
             task(3, ('b', 8, 'R'), deps=(2,)), task(4, ('far', 2, 'R')),
             task(5, ('a', 2, 'R'), deps=(4,))]
    cfg = Config(8, 1, 1, ready_prefetch=True)
    result = Simulator(tasks, cfg).run()
    assert result.prefetch_stats['prefetch_evicted_unused_count'] == 1
    assert result.prefetch_stats['prefetch_evicted_unused_bytes'] == 2
    assert result.prefetch_stats['prefetch_reload_count'] == 1
    assert result.prefetch_stats['prefetch_reload_bytes'] == 2
