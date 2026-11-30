import pytest

from nntile_sim.core.engine import Config
from nntile_sim.core.memory import memory_profile
from nntile_sim.core.scheduling.lrp import EXPECTED_RELEASE, schedule
from nntile_sim.core.validation import require_valid
from nntile_sim.model import Access, Task


def task(index, *accesses, duration=1, deps=None):
    return Task(str(index), str(index), None, tuple(Access(*a) for a in accesses),
                index, index + duration / 1e6, None,
                tuple(map(str, deps)) if deps is not None else (str(index - 1),) if index > 1 else ())


def run(tasks, policy, capacity, width=2, *, ready_prefetch=False):
    cfg = Config(capacity, 1, 1, chunk_size_bytes=width)
    result = schedule(tasks, cfg, policy, ready_prefetch=ready_prefetch)
    require_valid(tasks, cfg, result)
    memory_profile(tasks, cfg, result)
    return result.events


@pytest.mark.parametrize('policy,victim', [('lru', 'a:0'), ('belady', 'b:0')])
def test_rank_by_last_use_or_next_use(policy, victim):
    tasks = [task(1, ('a', 2, 'W')), task(2, ('b', 2, 'W')),
             task(3, ('c', 2, 'R')), task(4, ('a', 2, 'R')), task(5, ('b', 2, 'R'))]
    events = run(tasks, policy, capacity=4)
    first_drop = next(e for e in events if e.action == 'DROP')
    assert first_drop.handle == victim


@pytest.mark.parametrize('policy', ['lru', 'belady', EXPECTED_RELEASE])
def test_strict_fifo_waits_for_busy_chunk_then_compute_can_reuse_copy(policy):
    tasks = [task(1, ('c', 2, 'W'), ('b', 2, 'W'), ('a', 2, 'W')),
             task(2, ('b', 2, 'R'), duration=5),
             task(3, ('b', 2, 'R')),
             task(4, ('d', 2, 'W'), ('e', 2, 'W'), ('f', 2, 'W')),
             task(5, ('a', 2, 'R'), ('b', 2, 'R'), ('c', 2, 'R'))]
    events = run(tasks, policy, capacity=6)
    first, read, reuse, *_ = [e for e in events if e.lane == 'Compute']
    a, b, c = [e for e in events if e.lane == 'D2H']
    assert [e.handle for e in (a, b, c)] == ['a:0', 'b:0', 'c:0']
    assert a.start_us == first.end_us == read.start_us
    assert a.end_us < read.end_us
    assert b.start_us == read.end_us
    assert c.start_us == b.end_us == reuse.start_us
    drop = next(e for e in events if e.action == 'DROP' and e.handle == 'b:0')
    assert drop.start_us >= reuse.end_us > b.end_us
    assert drop.used_bytes_after < b.used_bytes_after


@pytest.mark.parametrize('policy', ['lru', 'belady', EXPECTED_RELEASE])
def test_two_versions_are_saved_at_production_of_each(policy):
    tasks = [task(1, ('a', 2, 'W')), task(2, ('b', 2, 'W')),
             task(3, ('a', 2, 'RW')), task(4, ('c', 2, 'W')),
             task(5, ('a', 2, 'R'))]
    events = run(tasks, policy, capacity=2)
    writes = [e for e in events if e.job_id in {'1', '3'}]
    transfers = [e for e in events if e.lane == 'D2H']
    assert [e.handle for e in transfers] == ['a:0', 'a:0']
    assert [e.start_us for e in transfers] == [e.end_us for e in writes]


def test_overwritten_and_final_versions_need_no_d2h():
    tasks = [task(1, ('a', 2, 'W')), task(2, ('b', 2, 'R')), task(3, ('a', 2, 'W'))]
    events = run(tasks, 'lru', capacity=2)
    assert [(e.action, e.handle) for e in events if e.lane in ('D2H', 'H2D')] == [('LOAD', 'b:0')]


def test_repeated_eviction_of_same_saved_version_has_one_writeback():
    tasks = [task(1, ('a', 2, 'W')), task(2, ('b', 2, 'W')),
             task(3, ('a', 2, 'R')), task(4, ('c', 2, 'W')),
             task(5, ('a', 2, 'R'))]
    events = run(tasks, 'belady', capacity=2)
    assert [e.handle for e in events if e.lane == 'D2H'] == ['a:0']
    assert [e.handle for e in events if e.lane == 'H2D'] == ['a:0', 'a:0']


def test_h2d_uses_input_order_and_can_overlap_unrelated_compute():
    tasks = [task(1, duration=5), task(2, ('z', 2, 'R'), ('a', 2, 'R'))]
    events = run(tasks, 'lru', capacity=4)
    first = next(e for e in events if e.lane == 'Compute')
    loads = [e for e in events if e.lane == 'H2D']
    assert [e.handle for e in loads] == ['z:0', 'a:0']
    assert loads[-1].end_us < first.end_us


@pytest.mark.parametrize('policy', ['lru', 'belady', EXPECTED_RELEASE])
def test_prefetch_loads_only_for_open_tasks_and_keeps_demand_priority(policy):
    tasks = [task(1, duration=10),
             task(2, ('near', 2, 'R'), deps=(1,)),
             task(3, ('far', 2, 'R'), deps=())]
    events = run(tasks, policy, capacity=4, ready_prefetch=True)
    c1, c2, _ = [e for e in events if e.lane == 'Compute']
    far, near = [e for e in events if e.lane == 'H2D']
    assert (far.handle, near.handle) == ('far:0', 'near:0')
    assert c1.start_us == far.start_us < far.end_us < c1.end_us
    assert c1.end_us == near.start_us < near.end_us == c2.start_us


def test_prefetch_leaves_capacity_for_all_intervening_tasks():
    tasks = [task(1, duration=10),
             task(2),
             task(3, ('a', 2, 'R'), ('c', 2, 'R')),
             task(4, ('far', 2, 'R'), deps=())]
    events = run(tasks, 'lru', capacity=4, ready_prefetch=True)
    c3 = next(e for e in events if e.job_id == '3')
    far = next(e for e in events if e.lane == 'H2D' and e.handle == 'far:0')
    assert far.start_us >= c3.end_us


def test_lrp_with_open_prefetch_keeps_the_same_eviction_plan_and_versions():
    tasks = [task(1, ('a', 2, 'W')), task(2, ('b', 2, 'W')),
             task(3, ('a', 2, 'RW')), task(4, ('c', 2, 'W')),
             task(5, ('a', 2, 'R'))]
    planned = run(tasks, 'belady', capacity=2)
    prefetch = run(tasks, 'belady', capacity=2, ready_prefetch=True)
    def plan_events(events):
        return [(e.lane, e.action, e.handle, e.job_id) for e in events
                if e.action in ('DROP','UNLOAD') or e.lane == 'Compute']
    assert plan_events(prefetch) == plan_events(planned)



@pytest.mark.parametrize('policy,victim', [
    ('lru', 'a:0'), ('belady', 'c:0'), (EXPECTED_RELEASE, 'b:0'),
])
def test_expected_release_accounts_for_writeback(policy, victim):
    tasks = [
        task(1, ('a', 2, 'W')), task(2, ('b', 2, 'R')), task(3, ('c', 2, 'W')),
        task(4, ('d', 2, 'W')), task(5, ('a', 2, 'R')), task(6, ('b', 2, 'R')),
        task(7, ('c', 2, 'R')),
    ]
    events = run(tasks, policy, capacity=6)
    assert next(e.handle for e in events if e.action == 'DROP') == victim


@pytest.mark.parametrize('victim', ['lru', 'belady', EXPECTED_RELEASE])
@pytest.mark.parametrize('sorting', [False, True])
def test_backward_drop_waits_for_h2d_even_when_no_compute_uses_the_load(victim, sorting):
    tasks = [task(1, ('a', 2, 'W'), duration=2), task(2, ('b', 2, 'R'), duration=2),
             task(3, ('a', 2, 'RW'), duration=2), task(4, ('c', 2, 'R'), ('d', 2, 'R'), duration=2),
             task(5, ('a', 2, 'R'), duration=2)]
    config = Config(4, .5, 1, chunk_size_bytes=2)
    selected = []

    def record_eviction(job, incoming, deficit, deadline, chosen, dirty, last_used):
        selected.append(f'{chosen.key[0]}:{chosen.key[1]}')

    result = schedule(tasks, config, victim, sorting=sorting, h2d_plan_order='backward',
                      on_eviction=record_eviction)
    require_valid(tasks, config, result)
    profile = memory_profile(tasks, config, result)
    assert profile['summary']['reserved']['peak_bytes'] == config.capacity_bytes
    drops = [event for event in result.events if event.action == 'DROP']
    assert [event.handle for event in drops] == selected
    first_compute = next(event for event in result.events if event.lane == 'Compute')
    early_drop = drops[0]
    load = next(event for event in result.events if event.action == 'LOAD' and event.handle == early_drop.handle)
    assert load.start_us < load.end_us <= early_drop.start_us <= first_compute.start_us
    assert sum(event.action == 'LOAD' and event.handle == early_drop.handle for event in result.events) >= 2


@pytest.mark.parametrize('order', ['consumer', 'backward'])
@pytest.mark.parametrize('victim', ['lru', 'belady', EXPECTED_RELEASE])
def test_planned_h2d_keeps_its_logical_victims_across_d2h_strategies(order, victim):
    from nntile_sim.core.scheduling.planned_schedule import schedule as schedule_plan

    tasks = [task(1, ('a', 2, 'W'), duration=2),
             task(2, duration=10),
             task(3, ('b', 2, 'W'), duration=2),
             task(4, ('a', 2, 'R'), duration=2)]
    cfg = Config(2, 1, 1, chunk_size_bytes=2)
    schedules = {}
    decisions = []
    for mode in ('lrp', 'evict'):
        chosen = []
        result = schedule_plan(tasks, cfg, victim, h2d='planned', d2h=mode,
                               h2d_plan_order=order, on_eviction=lambda *args: chosen.append(args))
        require_valid(tasks, cfg, result)
        schedules[mode] = result.events
        decisions.append(chosen)
    assert decisions[0] == decisions[1]
    def token(events):
        return [(event.action, event.handle) for event in events if event.action in ('LOAD', 'DROP')]

    assert token(schedules['lrp']) == token(schedules['evict'])
    for mode, events in schedules.items():
        producer, _, _, _ = [event for event in events if event.lane == 'Compute']
        save = next(event for event in events if event.lane == 'D2H')
        drop = next(event for event in events if event.action == 'DROP' and event.handle == save.handle)
        assert save.start_us >= producer.end_us and drop.start_us >= save.end_us
        if mode == 'lrp':
            assert save.start_us == producer.end_us
        else:
            assert save.end_us == drop.start_us


@pytest.mark.parametrize('sorting', [False, True])
def test_demand_with_lrp_keeps_h2d_after_previous_compute(sorting):
    from nntile_sim.core.scheduling.planned_schedule import schedule as schedule_plan

    tasks = [task(1, ('a', 2, 'W'), duration=5),
             task(2, ('b', 2, 'R'), duration=5),
             task(3, ('c', 2, 'W')),
             task(4, ('a', 2, 'R'))]
    cfg = Config(4, 1, 1, chunk_size_bytes=2)
    result = schedule_plan(tasks, cfg, 'lru', h2d='demand', d2h='lrp', sorting=sorting)
    require_valid(tasks, cfg, result)
    first, _, third, _ = [event for event in result.events if event.lane == 'Compute']
    loads = [event for event in result.events if event.lane == 'H2D']
    assert [event.handle for event in loads] == ['b:0', 'a:0']
    assert loads[0].start_us >= first.end_us
    assert loads[1].start_us >= third.end_us
