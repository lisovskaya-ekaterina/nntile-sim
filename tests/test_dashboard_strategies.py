from decimal import Decimal
from functools import partial

import pytest

import dashboard_server as server
from nntile_sim.core.engine import Config
from nntile_sim.core.scheduling.planned_execution import execute
from nntile_sim.core.scheduling.planned_schedule import D2H_TRIGGERS
from nntile_sim.core.scheduling.residency import plan
from nntile_sim.model import Access, Task
from test_global_planner import make_tasks


def configuration(h2d, victim='lru', d2h='evict', **extra):
    return dict(kind='strategies', h2d=h2d, victim=victim, d2h=d2h, **extra)


def all_configurations():
    configurations = [
        config
        for victim in server.VICTIM_POLICIES
        for config in (
            *(configuration(h2d, victim) for h2d in ('demand','prefetch')),
            *(configuration(h2d, victim, 'lrp', sorting=sorting)
              for h2d in ('planned','prefetch','demand') for sorting in ('off','on')),
            *(configuration('planned', victim, 'evict', h2d_plan_order=order)
              for order in ('consumer','backward')),
            *(configuration('planned', victim, 'lrp', sorting=sorting, h2d_plan_order='backward')
              for sorting in ('off','on')),
        )
    ]
    return [dict(item, residency_end=mode) for mode in server.RESIDENCY_END_MODES
            for item in configurations] + [
        {'kind': 'global-planner'},
    ]


@pytest.mark.parametrize('options,message', [
    (configuration('prefetch', d2h='lrp'), 'выберите Sorting'),
    (configuration('planned', d2h='lrp', sorting='off', h2d_plan_order='unknown'), 'порядок'),
    (configuration('prefetch', d2h='lrp', sorting='off', h2d_plan_order='backward'), 'порядок'),
    (configuration('prefetch', sorting='off'), 'только для LRP'),
    (configuration('demand', residency_end='split-after'), 'окончания резидентности'),
    (configuration(''), 'выберите H2D'),
    ({'kind':'global-planner','h2d':'demand'}, 'неизвестный тип'),
])
def test_unsupported_strategies_are_rejected(options, message):
    with pytest.raises(ValueError, match=message):
        server.requested_configurations({'configurations':[options]})


@pytest.mark.parametrize('order', ['topological','submit-time'])
def test_all_configurations_match_legacy_api(monkeypatch, order):
    tasks = [
        Task('1','write',None,(Access('a',16,'W'),),0,.001,None,(),Decimal('2')),
        Task('2','read',None,(Access('a',16,'R'),),1,1.001,None,('1',),Decimal('3')),
        Task('3','other',None,(Access('b',16,'R'),),2,2.001,None,(),Decimal('1')),
    ]
    monkeypatch.setattr(server, 'parse_tasks', lambda _: tasks)
    common = dict(trace='tasks_mbs1.rec', capacity_mib=10, chunk_mib=8 / server.MIB, h2d_gbps=12,
                  d2h_gbps=12, compute_order=order)
    response = server.run({**common,'configurations':all_configurations()})
    assert response['chunk_mib'] == common['chunk_mib']
    actual = response['results']
    assert len(actual) == 145
    assert {row['policy'] for row in actual} == server.POLICIES
    reference = server.run({**common,'policies':[row['policy'] for row in actual]})['results']
    for before, after in zip(reference, actual, strict=True):
        assert before['status'] == after['status'] == 'ok'
        assert before['events'] == after['events']
        assert before['makespan_us'] == after['makespan_us']
        assert after['validation'] == 'passed'
        assert {event['handle'] for event in after['events'] if event['lane'] == 'H2D'} == {'b:0', 'b:1'}
        compute = [event['job_id'] for event in after['events'] if event['lane'] == 'Compute']
        assert compute == (['1','2','3'] if order == 'topological' else ['3','1','2'])


@pytest.mark.parametrize('victim', server.VICTIM_POLICIES)
@pytest.mark.parametrize('h2d', ['demand', 'prefetch', 'planned'])
def test_sorting_is_only_available_in_the_lrp_branch(victim, h2d):
    item = configuration(h2d, victim, 'evict', sorting='on')
    with pytest.raises(ValueError, match='только для LRP'):
        server.requested_configurations({'configurations': [item]})


def test_dashboard_uses_one_bound_for_all_executors(monkeypatch):
    tasks = make_tasks([[('a', 'R')], [('b', 'W')]], {'a': 3, 'b': 5})
    evaluated = []
    lower_bound_details = server.lower_bound_details

    def track_bound(tasks, config):
        bounds = lower_bound_details(tasks, config)
        evaluated.append(bounds)
        return bounds

    monkeypatch.setattr(server, 'lower_bound_details', track_bound)
    results = run_logical_plan(monkeypatch, tasks, [
        configuration('demand'),
        configuration('prefetch', 'belady'),
        configuration('planned', 'expected-release'),
        configuration('planned', d2h='plan', executor='pack'),
        {'kind': 'global-planner'},
    ], capacity=12)
    [bounds] = evaluated
    assert {row['executor'] for row in results} == {'reactive', 'fifo', 'pack'}
    for row in results:
        assert row['lower_bound_us'] == bounds.lower_bound_us
        assert row['compute_bound_us'] == bounds.compute_bound_us


def run_logical_plan(monkeypatch, tasks, configurations, capacity, chunk=4):
    monkeypatch.setattr(server, 'parse_tasks', lambda _: tasks)
    request = dict(trace='tasks_mbs1.rec', capacity_mib=capacity / server.MIB,
                   chunk_mib=chunk / server.MIB, h2d_gbps=.001, d2h_gbps=.001,
                   compute_order='trace', configurations=configurations)
    results = server.run(request)['results']
    assert all(row['status'] == 'ok' for row in results), results
    return results


@pytest.mark.parametrize('d2h', ['evict', 'lrp', 'plan'])
@pytest.mark.parametrize('order', ['consumer', 'backward'])
@pytest.mark.parametrize('victim', ['historical-next-use', 'historical-clean-first'])
def test_logical_plan_configuration_matches_direct_components(monkeypatch, d2h, order, victim):
    tasks = make_tasks([[('a', 'R'), ('b', 'W')], [('a', 'R'), ('c', 'R')], [('b', 'R')]],
                       sizes={'a': 2, 'b': 3, 'c': 4})
    extras = {'sorting': 'off'} if d2h == 'lrp' else {}
    ordering = {'admission_order': 'reads-first-large'} if order == 'consumer' else {
        'backward_input_order': 'large-first', 'reverse_loads': True,
    }
    executor = 'pack' if d2h == 'plan' else 'fifo'
    options = configuration('planned', victim, d2h, executor=executor, h2d_plan_order=order,
                            prefetch_next=True, skip_overwritten='off', **ordering, **extras)
    [result] = run_logical_plan(monkeypatch, tasks, [options], capacity=12)
    run_plan = None if executor == 'pack' else partial(
        execute, h2d_strategy='planned', writeback_trigger=D2H_TRIGGERS[d2h])
    expected = plan(
        tasks, Config(12, 1, 1, 'trace', chunk_size_bytes=4),
        demand_order=order == 'consumer', sort_demand_admissions=order == 'consumer',
        large_first=True, reverse_loads=order == 'backward', prefetch_next=True,
        skip_overwritten=False, prefer_clean=victim == 'historical-clean-first',
        execute=run_plan,
    )
    assert result['executor'] == executor
    assert result['events'] == [vars(event) for event in expected.events]
    assert result['makespan_us'] == expected.makespan_us


def test_new_historical_policies_choose_different_victims(monkeypatch):
    tasks = make_tasks([[('a', 'W'), ('b', 'R')], [('d', 'W')], [('d', 'R'), ('c', 'R')],
                       [('b', 'R')], [('a', 'R')]], durations=[5] * 5)
    options = [configuration('planned', victim) for victim in (
        'historical-next-use', 'historical-clean-first')]
    results = run_logical_plan(monkeypatch, tasks, options, capacity=12)
    assert [next(event['handle'] for event in row['events'] if event['action'] == 'DROP')
            for row in results] == ['a:0', 'b:0']


def test_logical_plan_skip_overwritten_controls_d2h(monkeypatch):
    tasks = make_tasks([[('a', 'W')], [('b', 'R')], [('a', 'W')]])
    options = [configuration('planned', skip_overwritten=mode) for mode in ('auto', 'on', 'off')]
    automatic, skip, keep = run_logical_plan(monkeypatch, tasks, options, capacity=4)
    assert automatic['events'] == skip['events']
    assert [automatic['d2h_count'], skip['d2h_count'], keep['d2h_count']] == [0, 0, 1]


@pytest.mark.parametrize('h2d', ['demand', 'prefetch'])
def test_consumer_admissions_can_be_configured_for_lrp(monkeypatch, h2d):
    tasks = make_tasks([[('write', 'W'), ('small', 'R'), ('large', 'R')]],
                       sizes={'write': 3, 'small': 1, 'large': 4})
    options = [configuration(h2d, 'historical-next-use', 'lrp', sorting='off',
                             admission_order=order)
               for order in ('original', 'reads-first', 'reads-first-large')]
    results = run_logical_plan(monkeypatch, tasks, options, capacity=12)
    assert [[event['handle'] for event in row['events'] if event['lane'] == 'H2D']
            for row in results] == [['small:0', 'large:0'], ['small:0', 'large:0'], ['large:0', 'small:0']]
    # The first allocation has the same timestamp as the first LOAD. Event
    # order distinguishes trace order from the reads-first admission policy.
    assert results[0]['events'] != results[1]['events']


@pytest.mark.parametrize('options,message', [
    (configuration('prefetch', 'historical-next-use'), 'дедлайн логического запроса'),
    (configuration('demand', skip_overwritten='off'), 'не строит логический план'),
    (configuration('demand', d2h='lrp', sorting='off', prefetch_next=True), 'префикс текущей задачи'),
    (configuration('prefetch', d2h='lrp', sorting='off', prefetch_next=True), 'префикс текущей задачи'),
    (configuration('planned', h2d_plan_order='backward', admission_order='reads-first'), 'порядке потребления'),
    (configuration('planned', reverse_loads=True), 'при обратном проходе'),
    (configuration('planned', prefetch_next='true'), 'логическими значениями'),
    (configuration('planned', skip_overwritten='yes'), 'skip_overwritten'),
])
def test_logical_plan_incompatibilities_explain_the_reason(options, message):
    with pytest.raises(ValueError, match=message):
        server.requested_configurations({'configurations': [options]})


def test_explicit_executor_routes_and_preserves_auto_defaults(monkeypatch):
    tasks = make_tasks([[('a', 'R')], [('b', 'R')]])
    options = [
        configuration('demand'),
        configuration('demand', executor='auto'),
        configuration('demand', executor='reactive'),
        configuration('demand', executor='fifo'),
        configuration('prefetch', executor='fifo'),
        configuration('planned'),
        configuration('planned', executor='fifo'),
        configuration('planned', d2h='plan', executor='pack'),
    ]
    auto, explicit_auto, reactive, fifo, fifo_prefetch, planned, explicit_fifo, packed = (
        run_logical_plan(monkeypatch, tasks, options, capacity=8)
    )
    assert [row['executor'] for row in [auto, explicit_auto, reactive, fifo, fifo_prefetch, planned,
                                        explicit_fifo, packed]] == ['reactive'] * 3 + ['fifo'] * 4 + ['pack']
    assert auto['events'] == explicit_auto['events'] == reactive['events']
    assert planned['events'] == explicit_fifo['events']
    assert fifo['policy'] != reactive['policy']


def test_fifo_uses_lrp_trigger_and_pack_uses_stream_order(monkeypatch):
    tasks = make_tasks([[('a', 'W')], [('b', 'R')], [('a', 'R')], [('c', 'R'), ('b', 'R')], [('a', 'R')]],
                       durations=[10] * 5)
    options = [
        configuration('planned', 'lru', 'lrp', executor='fifo', sorting='off'),
        configuration('planned', 'lru', 'plan', executor='pack'),
    ]
    fifo, packed = run_logical_plan(monkeypatch, tasks, options, capacity=8)
    def writeback_start(row):
        return next(event['start_us'] for event in row['events'] if event['action'] == 'UNLOAD')
    assert writeback_start(fifo) < writeback_start(packed)
    assert fifo['sorting_passes'] == packed['sorting_passes'] == ()


@pytest.mark.parametrize('config,message', [
    (configuration('planned', executor='unknown'), 'Неизвестный исполнитель'),
    (configuration('planned', executor='reactive'), 'во время исполнения'),
    (configuration('demand', d2h='lrp', executor='reactive'), 'D2H при вытеснении'),
    (configuration('planned', d2h='plan', executor='fifo'), 'FIFO требует триггер D2H'),
    (configuration('planned', d2h='plan'), 'FIFO требует триггер D2H'),
    (configuration('planned', d2h='lrp', executor='pack'), 'не поддерживает триггеры FIFO'),
    (configuration('planned', executor='pack'), 'по порядку плана'),
    (configuration('prefetch', d2h='plan', executor='pack'), 'требует плановой H2D'),
    (configuration('planned', d2h='plan', executor='pack', sorting='on'), 'только для LRP'),
])
def test_executor_incompatibilities_explain_the_reason(config, message):
    with pytest.raises(ValueError, match=message):
        server.requested_configurations({'configurations': [config]})


@pytest.mark.parametrize('case', ['initial', 'backward', 'next-inputs', 'large-first', 'mrs'])
def test_pack_replays_raw_historical_branch_without_search(monkeypatch, case):
    from nntile_sim.core.scheduling import planner
    from nntile_sim.core.scheduling.residency_end import ResidencyEnd

    def unexpected(*args, **kwargs):
        pytest.fail('A raw historical branch must run without search or transformations')

    monkeypatch.setattr(server, 'global_schedule', unexpected)
    monkeypatch.setattr(planner, 'early_writes', unexpected)
    monkeypatch.setattr(planner, 'advance_writebacks', unexpected)

    basic = dict(victim='historical-next-use', h2d_plan_order='backward', skip_overwritten='off')
    options, reference = {
        'initial': ({}, {}),
        'backward': (
            dict(victim='historical-clean-first', reverse_loads=True, skip_overwritten='on'),
            dict(prefer_clean=True, reverse_loads=True, skip_overwritten=True),
        ),
        'next-inputs': (
            dict(h2d_plan_order='consumer', admission_order='reads-first', prefetch_next=True,
                 skip_overwritten='on', residency_end='release-dead'),
            dict(demand_order=True, prefetch_next=True, skip_overwritten=True,
                 residency_end=ResidencyEnd(release_dead=True)),
        ),
        'large-first': (
            dict(h2d_plan_order='consumer', admission_order='reads-first-large',
                 skip_overwritten='on', residency_end='spill-idle'),
            dict(demand_order=True, large_first=True, skip_overwritten=True,
                 residency_end=ResidencyEnd(release_dead=True, spill_idle=True)),
        ),
        'mrs': (
            dict(victim='expected-release', h2d_plan_order='consumer',
                 admission_order='reads-first', prefetch_next=True, skip_overwritten='on',
                 residency_end='spill-idle-pressure'),
            dict(victim_policy='expected-release', demand_order=True, prefetch_next=True,
                 skip_overwritten=True, residency_end=ResidencyEnd(release_dead=True, spill_idle=True,
                                                                  require_next_pressure=True, smallest_first=True)),
        ),
    }[case]
    tasks = make_tasks([[('a', 'W'), ('b', 'R')], [('d', 'W')], [('d', 'R'), ('c', 'R')],
                       [('b', 'R')], [('a', 'R')]], sizes={'a': 3, 'b': 1, 'c': 4, 'd': 2},
                       durations=[5] * 5)
    item = configuration('planned', d2h='plan', executor='pack', **(basic | options))
    [actual] = run_logical_plan(monkeypatch, tasks, [item], capacity=12)
    expected = plan(tasks, Config(12, 1, 1, 'trace', chunk_size_bytes=4), **reference)
    assert actual['executor'] == 'pack'
    assert actual['events'] == [vars(event) for event in expected.events]
    assert actual['makespan_us'] == expected.makespan_us
