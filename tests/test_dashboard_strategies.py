from decimal import Decimal

import pytest

import dashboard_server as server
from nntile_sim.model import Access, Task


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
