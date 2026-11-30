from dataclasses import replace

from nntile_sim.core.engine import Event, SimulationResult
from nntile_sim.core.scheduling import planner
from nntile_sim.core.scheduling.residency_end import ResidencyEnd
from nntile_sim.core.scheduling.search import ScheduleSearch
from nntile_sim.core.scheduling.split_candidates import split_candidates
from nntile_sim.model import Access, Task


def task(job, *handles):
    return Task(job, job, None, tuple(Access(handle, 1, 'R') for handle in handles),
                0, 1e-6, None, ())


def compute(job, start, end):
    return Event('Compute', job, None, job, start, end, 0)


def test_candidate_order_respects_gap_ties_access_order_and_uniqueness():
    tasks = [task('a', 'old'), task('b', 'y', 'y', 'x'), task('c', 'x'),
             task('d', 'q'), task('e', 'last')]
    events = [compute('a', 0, 1), compute('b', 5, 6),
              Event('H2D', 'LOAD', 'x:0', None, 5, 6, 1),
              compute('c', 6, 7), compute('d', 11, 12), compute('e', 12, 13)]
    # The equal gap before d is visited before the one before b.
    assert split_candidates(tasks, events) == [
        ('c', 'x'), ('b', 'y'), ('b', 'x'), ('a', 'old'),
    ]


def test_candidate_limit_and_three_compute_lookback():
    handles = tuple(f'h{i}' for i in range(26))
    tasks = [task('a', 'outside'), task('b', 'earliest'), task('c', 'earlier'),
             task('d', *handles), task('e', 'consumer')]
    events = [compute('a', 0, 1), compute('b', 1, 2), compute('c', 2, 3),
              compute('d', 3, 4), compute('e', 10, 11)]
    assert split_candidates(tasks, events) == [('d', handle) for handle in handles[:24]]
    tasks[3] = task('d', 'closest')
    assert split_candidates(tasks, events) == [('d', 'closest'), ('c', 'earlier'), ('b', 'earliest')]


def test_initial_idle_and_gap_at_threshold_are_excluded():
    tasks = [task('a', 'x'), task('b', 'y')]
    events = [compute('a', 0, 0), compute('b', 1e-6, 2)]
    assert split_candidates(tasks, events) == []
    assert split_candidates(tasks, [compute('a', 10, 11)]) == []


def test_search_stops_after_improving_first_candidate_to_bound(monkeypatch):
    tasks = [task('a', 'first', 'second'), task('b', 'third')]
    events = [compute('a', 0, 1), compute('b', 8, 9)]
    initial = SimulationResult(events, 9, 0, 0, 0, 2)
    attempted = []
    compared = []

    def plan(*args, **options):
        rule = options['residency_end']
        if rule.split_after is None:
            return initial
        attempted.append(options)
        return replace(initial, makespan_us=5)

    def early_writes(*args):
        candidate = args[-1]
        compared.append(candidate.makespan_us)
        return replace(candidate, makespan_us=4) if candidate.makespan_us == 5 else candidate

    monkeypatch.setattr(planner, 'plan', plan)
    monkeypatch.setattr(planner, 'early_writes', early_writes)
    search = ScheduleSearch(initial)
    planner.search_early_writes(tasks, None, search, bound=4)
    assert search.best.makespan_us == 4
    assert attempted == [dict(
        skip_overwritten=True, demand_order=True, large_first=True,
        residency_end=ResidencyEnd(release_dead=True, split_after=('a', 'first')),
    )]
    assert compared[-1] == 5
