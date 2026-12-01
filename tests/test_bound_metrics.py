from dataclasses import replace
from math import ulp
from types import SimpleNamespace

import pytest

from nntile_sim.core.engine import Config, Event, SimulationResult
from nntile_sim.core.scheduling import planner
from nntile_sim.core.scheduling.bounds import LowerBound, bound_metrics, bound_status
from nntile_sim.core.scheduling.planner_diagnostics import PlannerDiagnostics
from nntile_sim.core.scheduling.search import ScheduleSearch
from nntile_sim.core.validation import validate
from test_global_planner import make_tasks


@pytest.mark.parametrize(('gap', 'expected'), [
    (-1e-3, 'violated'), (-1e-7, 'reached'), (0.0, 'reached'),
    (1e-7, 'reached'), (1e-3, 'not-reached'),
])
def test_signed_bound_comparison(gap, expected):
    assert bound_status(10 + gap, 10) == expected
    observed = []
    search = ScheduleSearch(SimpleNamespace(makespan_us=10 + gap), observe=lambda *row: observed.append(row))
    assert search.reached_bound('test', 10) is (expected == 'reached')
    assert observed == [('bound', 'test', 10 + gap, 10, expected == 'reached')]


def test_rounding_at_large_makespans():
    bound = 1e12
    assert bound_status(bound - ulp(bound), bound) == 'reached'
    assert bound_status(bound - 8 * ulp(bound), bound) == 'violated'


def test_long_schedule_duration_roundoff_and_tampered_makespan():
    tasks = make_tasks([[] for _ in range(4097)], durations=[1 / 3] * 4097)
    tasks[0] = replace(tasks[0], end_time=1_000_000)
    now = 0.0
    events = []
    for task in tasks:
        end = now + task.duration_us
        events.append(Event('Compute', 'COMPUTE', None, task.job_id, now, end, 0))
        now = end
    cfg = Config(1, 1, 1, compute_order='trace')
    result = SimulationResult(events, now, 0, 0, 0, len(tasks))
    assert abs(events[-1].end_us - events[-1].start_us - tasks[-1].duration_us) > 1e-6
    assert validate(tasks, cfg, result)[0] == []
    assert validate(tasks, cfg, replace(result, makespan_us=now - ulp(now)))[0] == []

    # One microsecond is well inside the former relative isclose tolerance here.
    tampered = replace(result, makespan_us=now - 1)
    errors, _ = validate(tasks, cfg, tampered)
    assert len(errors) == 1 and 'makespan metric mismatch' in errors[0]
    bounds = LowerBound(now, now, now, now, 'compute')
    assert bound_metrics(bounds, tampered.makespan_us)['bound_status'] == 'violated'
    assert not ScheduleSearch(tampered).reached_bound('long', now)


def test_planner_does_not_stop_on_a_violated_bound(monkeypatch):
    monkeypatch.setattr(planner, 'lower_bound_us', lambda *_: 100.0)
    tasks = make_tasks([[('A', 'W')]], {'A': 1})
    config = Config(2, 1, 1, chunk_size_bytes=1, compute_order='trace')
    diagnostics = PlannerDiagnostics()
    result = planner.schedule(tasks, config, diagnostics=diagnostics)
    assert diagnostics.stop['reason'] == 'no-local-improvement'
    assert diagnostics.stop['bound_status'] == 'violated'
    assert diagnostics.stop['bound_gap_us'] == result.makespan_us - 100


def test_gap_and_idle_decomposition():
    bounds = LowerBound(80, 90, 85, 90, 'phase')
    metrics = bound_metrics(bounds, 100)
    assert metrics['bound_gap_us'] == 10
    assert metrics['bound_status'] == 'not-reached'
    assert metrics['optimality_gap_pct'] == pytest.approx(100 / 9)
    assert metrics['unavoidable_idle_lb_us'] == 10
    assert metrics['idle_gap_pct'] == 50


def test_zero_denominators_and_negative_roundoff():
    assert bound_metrics(LowerBound(0, 0, 0, 0, 'compute'), 0) == dict(
        bound_gap_us=0, bound_status='reached', optimality_gap_pct=None,
        unavoidable_idle_lb_us=0, idle_gap_pct=None,
    )
    bounds = LowerBound(10, 10, 10, 10, 'compute')
    assert bound_metrics(bounds, 10)['idle_gap_pct'] is None
    metrics = bound_metrics(bounds, 10 - 1e-7)
    assert metrics['bound_gap_us'] < 0
    assert metrics['bound_status'] == 'reached'
    assert metrics['optimality_gap_pct'] == 0
    assert metrics['idle_gap_pct'] is None


def test_violated_bound_keeps_signed_gap_and_suppresses_derived_metrics():
    metrics = bound_metrics(LowerBound(80, 90, 85, 90, 'phase'), 89)
    assert metrics == dict(bound_gap_us=-1, bound_status='violated', optimality_gap_pct=None,
                           unavoidable_idle_lb_us=None, idle_gap_pct=None)
