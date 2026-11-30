from dataclasses import replace

import pytest

import dashboard_server as server
from nntile_sim.core.engine import Config, Event
from nntile_sim.core.scheduling import schedule_passes
from nntile_sim.core.scheduling.packing import pack
from nntile_sim.core.scheduling.partial_prefetch import improve_prefetch
from nntile_sim.core.scheduling.prefetch_cleanup import remove_unused_prefetches
from test_dashboard_strategies import configuration, run_logical_plan
from test_global_planner import make_tasks
from test_lrp_sorting import task


def event(lane, action, handle=None, duration=0, job=None):
    return Event(lane, action, handle, job, 0, duration, 0)


def test_cleanup_accepts_equal_makespan_and_passes_run_in_order():
    tasks = [task(1, ('x', 1, 'R'), duration=10), task(2, ('y', 1, 'R'))]
    cfg = Config(3, 1, 1, chunk_size_bytes=1)
    original = pack(tasks, cfg, [
        event('H2D', 'LOAD', 'x:0', 1), event('Compute', '1', duration=10, job='1'),
        event('H2D', 'LOAD', 'y:0', 1), event('Memory', 'DROP', 'y:0'),
        event('H2D', 'LOAD', 'y:0', 1), event('Compute', '2', duration=1, job='2'),
    ])
    result, log = schedule_passes.run_passes(
        tasks, cfg, original, ('prefetch-cleanup', 'early-writes', 'prefetch-cleanup'),
        h2d='planned', d2h='plan',
    )
    assert result == remove_unused_prefetches(tasks, cfg, original)
    assert [row['name'] for row in log] == ['prefetch-cleanup', 'early-writes', 'prefetch-cleanup']
    assert [row['reason'] for row in log] == ['equal-cleanup', 'no-candidate', 'no-candidate']
    assert [row['accepted'] for row in log] == [True, False, False]
    assert all(row['before_us'] == row['after_us'] and row['delta_us'] == 0 for row in log)


def test_prioritize_checks_h2d_readiness_and_logs_candidate():
    tasks = [task(1), task(2, ('near', 2, 'R'), deps=(1,)), task(3, ('far', 2, 'R'))]
    cfg = Config(4, 1, 1, chunk_size_bytes=2)
    original = pack(tasks, cfg, [
        event('Compute', '1', duration=1, job='1'), event('H2D', 'LOAD', 'far:0', 2),
        event('H2D', 'LOAD', 'near:0', 2), event('Compute', '2', duration=1, job='2'),
        event('Compute', '3', duration=1, job='3'),
    ])
    kwargs = dict(d2h='plan', passes=('prioritize-consumers',))
    result, [step] = schedule_passes.run_passes(tasks, cfg, original, h2d='planned', **kwargs)
    assert step['accepted'] and step['delta_us'] < 0
    assert step['after_us'] == result.makespan_us == step['candidate_us']
    rejected, [step] = schedule_passes.run_passes(tasks, cfg, original, h2d='prefetch', **kwargs)
    assert rejected is original
    assert step['reason'] == 'h2d-readiness' and not step['accepted']
    assert step['candidate_us'] < step['before_us'] == step['after_us']


def test_improve_prefetch_uses_the_historical_local_search():
    tasks = make_tasks([[('A', 'R')], [('P', 'W')], [('X', 'R')], [('A', 'R')]],
                       dict.fromkeys('APX', 10), [1, 100, 100, 1])
    cfg = Config(20, 1, 1, chunk_size_bytes=10, compute_order='trace')
    def compute(i):
        return event('Compute', 'op', duration=tasks[i].duration_us, job=str(i))
    original = pack(tasks, cfg, [
        event('H2D', 'LOAD', 'A:0', 10), compute(0), event('Memory', 'ALLOC', 'P:0'),
        compute(1), event('Memory', 'DROP', 'P:0'), event('H2D', 'LOAD', 'X:0', 10),
        compute(2), compute(3),
    ])
    result, [log] = schedule_passes.run_passes(tasks, cfg, original, ('improve-prefetch',),
                                            h2d='planned', d2h='plan')
    assert result == improve_prefetch(tasks, cfg, original)
    assert log['accepted'] and log['delta_us'] == pytest.approx(-10)


@pytest.mark.parametrize('name', ['advance-writebacks', 'early-writes', 'prioritize-consumers'])
def test_timing_passes_reject_equal_makespan(name, monkeypatch):
    cfg = Config(1, 1, 1, chunk_size_bytes=1)
    tasks = [task(1, ('x', 1, 'R'), duration=10), task(2, ('y', 1, 'R'))]
    original = pack(tasks, cfg, [
        event('H2D', 'LOAD', 'x:0', 1), event('Compute', '1', duration=10, job='1'),
        event('Memory', 'DROP', 'x:0'), event('H2D', 'LOAD', 'y:0', 1),
        event('Compute', '2', duration=1, job='2'),
    ])
    candidate = replace(original, events=original.events[:-1] + [
        replace(original.events[-1], action='another-label')])
    monkeypatch.setitem(schedule_passes.PASSES, name, lambda *_: candidate)
    result, [log] = schedule_passes.run_passes(tasks, cfg, original, (name,), h2d='planned', d2h='plan')
    assert result is original and log['reason'] == 'no-improvement'


def test_invalid_candidate_does_not_prevent_later_pass(monkeypatch):
    cfg = Config(1, 1, 1, chunk_size_bytes=1)
    tasks = [task(1, ('x', 1, 'R'), duration=10)]
    original = pack(tasks, cfg, [event('H2D', 'LOAD', 'x:0', 1), event('Compute', '1', duration=10, job='1')])
    broken = replace(original, makespan_us=2, events=original.events[1:])
    monkeypatch.setitem(schedule_passes.PASSES, 'early-writes', lambda *_: broken)
    result, log = schedule_passes.run_passes(tasks, cfg, original, ('early-writes', 'prefetch-cleanup'),
                                           h2d='planned', d2h='plan')
    assert result is original
    assert [step['reason'] for step in log] == ['invalid-schedule', 'no-candidate']
    assert log[0]['candidate_us'] == 2 and log[1]['before_us'] == original.makespan_us


def test_passes_follow_legacy_sorting_and_are_available_with_every_executor(monkeypatch):
    tasks = [task(1, ('x', 1, 'R'))]
    settings = [
        configuration('demand', executor='reactive'),
        configuration('planned', d2h='lrp', executor='fifo', sorting='on'),
        configuration('planned', d2h='plan', executor='pack'),
    ]
    baseline = run_logical_plan(monkeypatch, tasks, settings, capacity=4)
    changed = run_logical_plan(monkeypatch, tasks, [
        dict(item, passes=['early-writes', 'advance-writebacks']) for item in settings
    ], capacity=4)
    for left, right in zip(baseline, changed, strict=True):
        assert left['events'] == right['events']
        assert left['sorting_passes'] == right['sorting_passes']
        assert left['pass_log'] == []
        assert [step['name'] for step in right['pass_log']] == ['early-writes', 'advance-writebacks']


@pytest.mark.parametrize('passes', ['early-writes', [False], ['unknown-pass']])
def test_api_rejects_malformed_pass_lists(passes):
    with pytest.raises(ValueError, match='преобразован'):
        server.requested_configurations({'configurations': [configuration('demand', passes=passes)]})


def test_early_writes_obeys_eviction_trigger():
    cfg = Config(2, 1, 1, chunk_size_bytes=1, compute_order='trace')
    tasks = make_tasks([[('a', 'W')], [('b', 'R')], [('a', 'R')], [('b', 'R'), ('c', 'R')],
                       [('a', 'R')]], durations=[10] * 5)
    from nntile_sim.core.scheduling.residency import plan

    original = plan(tasks, cfg, demand_order=True, victim_policy='lru')
    accepted, [plan_step] = schedule_passes.run_passes(
        tasks, cfg, original, ('early-writes',), h2d='planned', d2h='plan',
    )
    rejected, [evict_step] = schedule_passes.run_passes(
        tasks, cfg, original, ('early-writes',), h2d='planned', d2h='evict',
    )
    assert plan_step['accepted'] and accepted.makespan_us < original.makespan_us
    assert evict_step['reason'] == 'd2h-eviction' and rejected is original


def test_legacy_sorting_keeps_its_queue_reordering(monkeypatch):
    tasks = [task(1, ('c', 2, 'W'), ('b', 2, 'W'), ('a', 2, 'W')),
             task(2, ('b', 2, 'R'), duration=5), task(3, ('b', 2, 'R')),
             task(4, ('d', 2, 'W'), ('e', 2, 'W'), ('f', 2, 'W')),
             task(5, ('a', 2, 'R'), ('b', 2, 'R'), ('c', 2, 'R'))]
    settings = configuration('planned', 'lru', 'lrp', executor='fifo', sorting='on')
    before, after = run_logical_plan(monkeypatch, tasks, [
        settings, dict(settings, passes=['prefetch-cleanup'])
    ], capacity=6, chunk=2)
    assert before['sorting_passes'] == after['sorting_passes'] == ('advance_writebacks',)
    assert before['events'] == after['events']
    assert after['pass_log'][0]['before_us'] == before['makespan_us']
    fifo, additional = run_logical_plan(monkeypatch, tasks, [
        dict(settings, sorting='off'),
        dict(settings, sorting='off', passes=['advance-writebacks']),
    ], capacity=6, chunk=2)
    assert fifo['events'] == additional['events']
    [decision] = additional['pass_log']
    assert decision['candidate_us'] < decision['before_us']
    assert decision['reason'] == 'd2h-lrp' and not decision['accepted']
