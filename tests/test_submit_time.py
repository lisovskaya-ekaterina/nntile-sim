from dataclasses import replace
from decimal import Decimal

import pytest

from nntile_sim.core.engine import Config, SimulationError, Simulator, order_tasks
from nntile_sim.core.global_planner import schedule as global_schedule
from nntile_sim.core.scheduling.lrp import LRP_POLICIES, schedule as lrp_schedule
from nntile_sim.core.validation import require_valid
from nntile_sim.model import Access, Task
from nntile_sim.parser import parse_tasks


def task(job, start, submitted=None, *, submit_order=None, deps=(), read=()):
    return Task(job, job, None, tuple(Access(h, 2, 'R') for h in read),
                start, start + .001, submit_order, deps,
                Decimal(submitted) if submitted is not None else None)


def test_parser_stores_exact_submit_time(tmp_path):
    trace = tmp_path / 'tasks.rec'
    trace.write_text(
        'Name: T\nJobId: 1\nStartTime: 4\nEndTime: 5\nHandles: a\nModes: R\n'
        'Sizes: 2\nSubmitTime: 9000.1234567890123456789\nSubmitOrder: 2\n',
        encoding='utf-8',
    )
    [actual] = parse_tasks(trace)
    assert actual.submit_time == Decimal('9000.1234567890123456789')
    assert actual.submit_order == 2


def test_submit_time_orders_ties_and_missing_tasks_deterministically():
    tasks = [task('b', 0, '1', submit_order=2), task('a', 1, '1', submit_order=2),
             task('c', 2, '1', submit_order=1), task('early', 3, '0'),
             task('unknown2', 5), task('unknown1', 4), task('z', 0, '1')]
    expected = ['unknown1', 'unknown2', 'early', 'c', 'a', 'b', 'z']
    for input_order in (tasks, tasks[::-1]):
        assert [t.job_id for t in order_tasks(input_order, 'submit-time')] == expected


@pytest.mark.parametrize('missing', [False, True])
def test_submit_time_cites_dependency_conflict(missing):
    tasks = [task('producer', 0, '2'), task('consumer', 1, None if missing else '1',
                                          deps=('producer',))]
    with pytest.raises(SimulationError, match=r'JobId producer \(SubmitTime=2\).*JobId consumer'):
        order_tasks(tasks, 'submit-time')


def test_belady_uses_future_order_from_submit_time():
    tasks = [task(job, i, stamp, read=(handle,)) for i, (job, stamp, handle) in enumerate(
        [('1','1','a'), ('2','2','b'), ('3','3','c'), ('4','5','a'), ('5','4','b')]
    )]
    cfg = Config(4, 1, 1, memory_policy='belady-demand')
    topo = Simulator(tasks, cfg).run()
    submit = Simulator(tasks, replace(cfg, compute_order='submit-time')).run()
    assert next(e.handle for e in topo.events if e.action == 'DROP') == 'b'
    assert next(e.handle for e in submit.events if e.action == 'DROP') == 'a'


@pytest.mark.parametrize('policy', ['lru', 'belady'])
@pytest.mark.parametrize('prefetch', [False, True])
def test_submit_time_reactive_compute_order(policy, prefetch):
    tasks = [task('1', 0, '9001', read=('a',)), task('2', 1, '9000', read=('b',))]
    cfg = Config(8, 1, 1, compute_order='submit-time',
                 memory_policy=f'{policy}-demand', ready_prefetch=prefetch)
    result = Simulator(tasks, cfg).run()
    require_valid(tasks, cfg, result, whole_handles=True)
    assert [e.job_id for e in result.events if e.lane == 'Compute'] == ['2', '1']
    assert min(e.start_us for e in result.events) == 0


@pytest.mark.parametrize('policy', [*LRP_POLICIES, 'global-planner'])
def test_submit_time_planned_compute_order(policy):
    tasks = [task('1', 0, '9002', read=('a',)),
             task('2', 1, '9000', read=('b',)), task('3', 2, '9001', deps=('2',))]
    cfg = Config(8, 1, 1, compute_order='submit-time', chunk_size_bytes=2)
    result = (global_schedule(tasks, cfg) if policy == 'global-planner'
              else lrp_schedule(tasks, cfg, *LRP_POLICIES[policy]))
    require_valid(tasks, cfg, result)
    assert [e.job_id for e in result.events if e.lane == 'Compute'] == ['2', '3', '1']
    assert min(e.start_us for e in result.events) == 0
