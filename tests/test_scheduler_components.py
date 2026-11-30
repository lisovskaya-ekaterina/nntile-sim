from dataclasses import replace
from functools import partial
from math import inf

import pytest

from nntile_sim.chunks import split_into_chunks
from nntile_sim.core.engine import Config, SimulationResult
from nntile_sim.core.scheduling.h2d_requests import order_backward_inputs, order_consumer_admissions
from nntile_sim.core.scheduling.mrs import Candidate
from nntile_sim.core.scheduling.packing import pack_plan
from nntile_sim.core.scheduling.planned_execution import execute
from nntile_sim.core.scheduling.planned_schedule import D2H_TRIGGERS
from nntile_sim.core.scheduling.residency import build_plan
from nntile_sim.core.scheduling.residency_admission import admit_next_inputs
from nntile_sim.core.scheduling.residency_end import ResidencyEnd
from nntile_sim.core.scheduling.residency_writeback import needs_writeback
from nntile_sim.core.scheduling.search import ScheduleSearch, strategy_combinations
from nntile_sim.core.scheduling.victim_ranking import historical_rank
from nntile_sim.core.validation import require_valid
from test_global_planner import make_tasks


def test_next_input_admission_charges_existing_residency_and_preserves_order():
    chunks = {chunk.key: chunk for name in 'CABD' for chunk in split_into_chunks(name, 3, 4)}
    current, existing, new, skipped = chunks
    admissions = []
    protected = admit_next_inputs(
        {current: (False, True)},
        {key: (True, False) for key in (existing, new, skipped)},
        chunks, 12, lambda key, pinned: admissions.append((key, set(pinned))),
    )
    assert admissions == [(existing, {current}), (new, {current, existing})]
    assert protected == {current, existing, new}


def test_ordering_compares_payload_and_preserves_historical_ties():
    chunks = {chunk.key: chunk for name, size in [('a', 2), ('b', 4), ('c', 2), ('d', 4)]
              for chunk in split_into_chunks(name, size, 4)}
    a, b, c, d = chunks
    modes = {a: (True, False), b: (True, False), c: (True, False), d: (False, True)}
    assert [key for key, _ in order_backward_inputs(modes, chunks, large_first=True)] == [c, a, d, b]
    assert [key for key, _ in order_backward_inputs(
        modes, chunks, large_first=True, reverse_loads=True)] == [b, d, a, c]
    assert [key for key, _ in order_consumer_admissions(modes, chunks, large_first=True)] == [b, a, c, d]


def test_version_preservation_and_historical_victim_ranking():
    assert needs_writeback(True, True, False)
    assert not needs_writeback(True, True, False, skip_overwritten=True)
    assert needs_writeback(True, True, True, skip_overwritten=True)
    assert not needs_writeback(True, False, False)
    clean = Candidate(('clean', 0), 4, 4, 2, False, 3, 9, True)
    dirty = Candidate(('dirty', 0), 4, 1, 2, True, 4, 13, True)
    def winner(candidates, deadline, *, prefer_clean=False):
        def rank(candidate):
            return historical_rank(candidate.key, candidate.last_end_us, candidate.payload_bytes,
                                   candidate.needs_writeback, candidate.next_index, deadline, 1,
                                   prefer_clean=prefer_clean)

        return max(candidates, key=rank)

    assert winner([clean, dirty], 2) == clean
    assert winner([clean, dirty], 3) == dirty
    assert winner([clean, dirty], 3, prefer_clean=True) == clean
    other = dirty._replace(key=('later', 0), next_index=inf)
    assert winner([clean, dirty, other], 3) == other
    tied = dirty._replace(key=('last', 0))
    assert winner([dirty, tied], 3) == tied


@pytest.mark.parametrize('victim', [None, 'lru', 'belady', 'expected-release'])
@pytest.mark.parametrize('executor', [pack_plan, *(
    partial(execute, h2d_strategy='planned', writeback_trigger=trigger)
    for trigger in D2H_TRIGGERS.values()
)])
@pytest.mark.parametrize('capacity', [2, 3])
def test_execute_independent_residency_plan(victim, executor, capacity):
    tasks = make_tasks([[('a', 'R'), ('b', 'W')], [('a', 'R'), ('c', 'R')], [('b', 'R')]])
    cfg = Config(capacity, 1, 1, chunk_size_bytes=1, compute_order='trace')
    ordered, operations, accesses, chunks = build_plan(
        tasks, cfg, demand_order=True, prefetch_next=True, large_first=True,
        skip_overwritten=True, victim_policy=victim, residency_end=ResidencyEnd(release_dead=True),
    )
    expected_loads = ['a:0', 'c:0'] if capacity == 2 else ['c:0', 'a:0']
    assert [op.handle for op in operations if op.action == 'LOAD'][:2] == expected_loads
    assert any(op.action == 'UNLOAD' for op in operations) == (capacity == 2)
    require_valid(tasks, cfg, executor(ordered, cfg, operations, accesses, chunks))


def test_combination_order_and_search_acceptance_are_caller_controlled():
    assert list(strategy_combinations(reverse=(False, True), victim=('lru', 'belady'))) == [
        {'reverse': False, 'victim': 'lru'}, {'reverse': False, 'victim': 'belady'},
        {'reverse': True, 'victim': 'lru'}, {'reverse': True, 'victim': 'belady'},
    ]
    initial = SimulationResult([], 10.0, 0, 0, 0, 0)
    tied = replace(initial)
    faster = replace(initial, makespan_us=9.5)
    search = ScheduleSearch(initial)
    assert not search.consider('example', 'strict', tied)
    assert search.best is initial
    assert search.consider('example', 'ties', tied, accept_ties=True)
    assert search.best is tied
    assert not search.consider('example', 'threshold', faster, minimum_gain_us=.5)
    assert not search.consider('example', 'invalid', faster, admissible=lambda _: False)
    assert search.consider('example', 'valid', faster)
    assert search.reached_bound('example', 9.5)
