import pytest

from nntile_sim.core.engine import Config
from nntile_sim.core.reloads import reload_activity
from nntile_sim.core.scheduling.strategies import STRATEGIES_BY_POLICY
from nntile_sim.core.validation import require_valid
from nntile_sim.model import Access, Task


def task(i, *accesses):
    return Task(str(i), f'task{i}', None, tuple(Access(*access) for access in accesses),
                0, 8e-6, None, (str(i-1),) if i else ())


@pytest.mark.parametrize('policy', [
    'lru-demand', 'belady-prefetch', 'expected-release-planned-consumer-evict',
    'lru-lrp-demand', 'belady-lrp-prefetch', 'expected-release-lrp-sorted',
])
@pytest.mark.parametrize('mode,capacity,expected', [
    ('release-dead', 12, []),
    ('spill-idle', 12, ['large:0', 'small:0']),
    ('spill-idle-pressure', 12, []),
    ('spill-idle-pressure', 8, ['small:0', 'large:0']),
])
def test_spill_snapshot_and_actual_reload_bytes(policy, mode, capacity, expected):
    tasks = [
        task(0, ('large', 3, 'W'), ('small', 1, 'W')),
        task(1, ('next', 4, 'R')),
        task(2, ('large', 3, 'R'), ('small', 1, 'R')),
    ]
    strategy = STRATEGIES_BY_POLICY[f'{policy}-{mode}']
    cfg = Config(capacity, 1, 1, chunk_size_bytes=4,
                 memory_policy=f'{strategy.victim}-demand' if strategy.reactive else 'lru-demand',
                 ready_prefetch=strategy.reactive and strategy.h2d == 'prefetch')
    result = strategy.run(tasks, cfg)
    require_valid(tasks, cfg, result)
    counts = reload_activity(tasks, cfg, result)
    assert result.spill_drops == {(chunk, 1) for chunk in expected}
    assert counts == dict(reload_count=len(expected), reload_bytes=4 if expected else 0,
                          spill_reload_count=len(expected), spill_reload_bytes=4 if expected else 0)
    first_drop = {}
    for event in result.events:
        if event.action == 'DROP' and event.handle in expected:
            first_drop.setdefault(event.handle, event.start_us)
    assert list(first_drop) == expected
    if expected and strategy.d2h == 'evict':
        for load in (event for event in result.events if event.lane == 'H2D' and event.handle in expected):
            save = next(event for event in result.events if event.lane == 'D2H' and event.handle == load.handle)
            assert save.end_us <= first_drop[load.handle] <= load.start_us


def test_spill_preserves_residency_for_immediately_following_consumer():
    tasks = [task(0, ('a', 3, 'W')), task(1, ('a', 3, 'R'))]
    cfg = Config(4, 1, 1, chunk_size_bytes=4)
    result = STRATEGIES_BY_POLICY['lru-demand-spill-idle'].run(tasks, cfg)
    require_valid(tasks, cfg, result)
    assert not result.spill_drops
    assert reload_activity(tasks, cfg, result)['reload_count'] == 0


def test_reload_does_not_cross_full_overwrite():
    tasks = [task(0, ('a', 3, 'R')), task(1, ('a', 3, 'W')), task(2, ('a', 3, 'R'))]
    cfg = Config(4, 1, 1, chunk_size_bytes=4)
    result = STRATEGIES_BY_POLICY['lru-demand-spill-idle'].run(tasks, cfg)
    require_valid(tasks, cfg, result)
    assert result.voluntary_residency_ends == 2
    assert reload_activity(tasks, cfg, result)['reload_count'] == 0


@pytest.mark.parametrize('policy', ['lru-demand', 'belady-prefetch', 'expected-release-lrp'])
@pytest.mark.parametrize('mode', ['spill-idle', 'spill-idle-pressure'])
def test_equal_size_spills_keep_task_access_order(policy, mode):
    tasks = [
        task(0, ('z', 3, 'W'), ('a', 3, 'W')),
        task(1, ('next', 4, 'R')),
        task(2, ('z', 3, 'R'), ('a', 3, 'R')),
    ]
    strategy = STRATEGIES_BY_POLICY[f'{policy}-{mode}']
    cfg = Config(8, 1, 1, chunk_size_bytes=4,
                 memory_policy=f'{strategy.victim}-demand' if strategy.reactive else 'lru-demand',
                 ready_prefetch=strategy.reactive and strategy.h2d == 'prefetch')
    result = strategy.run(tasks, cfg)
    require_valid(tasks, cfg, result)
    assert [event.handle for event in result.events if event.action == 'DROP'][:2] == ['z:0', 'a:0']
