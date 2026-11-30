from math import inf

import pytest

from nntile_sim.core.engine import Config, VICTIM_POLICIES
from nntile_sim.core.scheduling.residency import plan
from nntile_sim.core.scheduling.residency_end import ResidencyEnd
from nntile_sim.model import Access, Task


@pytest.mark.parametrize('rule,index,reads,pressure,expected', [
    (ResidencyEnd(), inf, False, False, False),
    (ResidencyEnd(spill_idle=True, split_after=('job', 'a')), 4, True, True, False),
    (ResidencyEnd(release_dead=True), inf, False, False, True),
    (ResidencyEnd(release_dead=True), 4, False, False, True),
    (ResidencyEnd(release_dead=True), 4, True, True, False),
    (ResidencyEnd(release_dead=True, spill_idle=True), 3, True, True, False),
    (ResidencyEnd(release_dead=True, spill_idle=True), 4, True, False, True),
    (ResidencyEnd(release_dead=True, spill_idle=True, require_next_pressure=True), 4, True, False, False),
    (ResidencyEnd(release_dead=True, spill_idle=True, require_next_pressure=True), 4, True, True, True),
    (ResidencyEnd(release_dead=True, split_after=('job', 'a')), 3, True, False, True),
    (ResidencyEnd(release_dead=True, split_after=('other', 'a')), 3, True, False, False),
    (ResidencyEnd(release_dead=True, split_after=('job', 'b')), 3, True, False, False),
])
def test_end_residency_rules(rule, index, reads, pressure, expected):
    assert rule.should_end(job_id='job', handle='a', task_index=2, next_index=index,
                           next_reads=reads, next_pressure=pressure) is expected


@pytest.mark.parametrize('victim', VICTIM_POLICIES)
@pytest.mark.parametrize('capacity,require_pressure,smallest_first,expected', [
    (8, True, True, ['small:0', 'large:0']),
    (12, True, True, []),
    (12, False, False, ['large:0', 'small:0']),
])
def test_spill_uses_one_pressure_snapshot_and_its_own_order(
        victim, capacity, require_pressure, smallest_first, expected):
    def task(index, *accesses):
        return Task(str(index), 'task', None, tuple(Access(*access) for access in accesses),
                    0, 1e-6, None, (str(index-1),) if index else ())

    tasks = [
        task(0, ('large', 3, 'W'), ('small', 1, 'W')),
        task(1, ('next', 4, 'R')),
        task(2, ('large', 3, 'R'), ('small', 1, 'R')),
    ]
    rule = ResidencyEnd(release_dead=True, spill_idle=True,
                        require_next_pressure=require_pressure, smallest_first=smallest_first)

    def logical_operations(tasks, config, operations, accesses, info):
        return operations

    events = plan(tasks, Config(capacity, 1, 1, chunk_size_bytes=4), demand_order=True,
                  victim_policy=victim, residency_end=rule, execute=logical_operations)
    end_of_first_compute = next(i for i, event in enumerate(events) if event.lane == 'Compute')
    after_first = events[end_of_first_compute+1:]
    next_admission = next(i for i, event in enumerate(after_first) if event.handle == 'next:0')
    assert [event.handle for event in after_first[:next_admission] if event.action == 'DROP'] == expected
    if expected:
        assert [(event.action, event.handle) for event in after_first[:next_admission]] == [
            (action, handle) for handle in expected for action in ('UNLOAD', 'DROP')
        ]
