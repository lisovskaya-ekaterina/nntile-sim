from dataclasses import replace

import dashboard_server as server
from nntile_sim.core.engine import Config, SimulationResult
from nntile_sim.core.scheduling.planner import schedule
from nntile_sim.core.scheduling.planner_diagnostics import PlannerDiagnostics, journal_sha256
from nntile_sim.core.scheduling.residency_end import ResidencyEnd
from test_lrp_sorting import task


def test_dashboard_exports_verified_constructor_request(monkeypatch):
    tasks = [task(1, ('x', 1, 'R')), task(2, ('x', 1, 'R'), deps=(1,))]
    monkeypatch.setattr(server, 'parse_tasks', lambda path: tasks)
    request = dict(trace='tasks_mbs1.rec', configurations=[{'kind': 'global-planner'}],
                   capacity_mib=1, chunk_mib=1, h2d_gbps=1, d2h_gbps=2)
    [result] = server.run(request)['results']
    report = result['planner_diagnostics']
    assert report['source']['executor'] == 'pack'
    assert report['source']['compute_order'] == 'topological'
    assert report['source']['skip_overwritten'] == 'off'
    assert report['found_at']['stage'] == 'initial'
    assert report['stop']['reason'] == 'lower-bound'
    assert report['passes'] == ()
    assert report['replay']['missing'] == []
    assert report['replay']['status'] == 'verified'
    assert report['replay']['journal_sha256'] == report['replay']['constructor_journal_sha256']
    [replayed] = server.run(report['replay']['request'])['results']
    assert replayed['events'] == result['events']
    assert replayed['makespan_us'] == result['makespan_us']


def test_switching_branch_keeps_only_the_winning_lineage_and_reports_split():
    cfg = Config(4, 1, 1, chunk_size_bytes=1, compute_order='submit-time')
    result = SimulationResult([], 5, 0, 0, 0, 0)
    diagnostics = PlannerDiagnostics()
    first = diagnostics.branch('initial', None, result)
    diagnostics.accept(first, 'initial-writeback', 'advance_writebacks',
                       name='advance-writebacks', before=result, after=replace(result, makespan_us=4))
    split = diagnostics.branch(
        'split', ('17', 'x'), result, demand_order=True, large_first=True,
        residency_end=ResidencyEnd(release_dead=True, split_after=('17', 'x')),
    )
    final = replace(result, makespan_us=3)
    diagnostics.accept(split, 'split', ('17', 'x'), name='early-writes', before=result, after=final)
    report = diagnostics.report('test.rec', cfg, final)
    assert report['source']['residency_options']['split_after'] == ('17', 'x')
    assert report['source']['admission_order'] == 'reads-first-large'
    assert report['source']['makespan_us'] == 5
    assert [step['name'] for step in report['passes']] == ['early-writes']
    assert report['replay']['status'] == 'unsupported'
    assert 'Split After' in report['replay']['missing'][0]


def test_diagnostics_preserve_search_observer_and_result():
    tasks = [task(1, ('x', 1, 'W'), ('y', 1, 'W')),
             task(2, ('z', 1, 'W')), task(3, ('x', 1, 'R'), ('y', 1, 'R'))]
    cfg = Config(2, 1, 1, chunk_size_bytes=1)
    original, recorded = [], []
    before = schedule(tasks, cfg, observe=lambda *event: original.append(event))
    tracker = PlannerDiagnostics()
    after = schedule(tasks, cfg, diagnostics=tracker, observe=lambda *event: recorded.append(event))
    assert original == recorded
    assert before.makespan_us == after.makespan_us
    assert journal_sha256(before.events) == journal_sha256(after.events)
    report = tracker.report('test.rec', cfg, after)
    assert report['stop']['makespan_us'] == after.makespan_us
    if report['passes']:
        assert report['passes'][-1]['after_us'] == after.makespan_us
