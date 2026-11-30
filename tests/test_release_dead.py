from decimal import Decimal

import pytest

from nntile_sim.core.engine import Config
from nntile_sim.core.scheduling.strategies import STRATEGIES_BY_POLICY
from nntile_sim.core.validation import require_valid
from nntile_sim.model import Access, Task


@pytest.mark.parametrize('name', [
    name for name, strategy in STRATEGIES_BY_POLICY.items() if strategy.release_dead
])
@pytest.mark.parametrize('order', ['topological', 'submit-time'])
def test_release_dead_before_overwrite_and_after_final_use(name, order):
    strategy = STRATEGIES_BY_POLICY[name]
    tasks = [
        Task(str(index), f'task{index}', None, (Access('a', 2, mode),), index, index + 4e-6,
             None, (str(index-1),) if index else (), Decimal(index))
        for index, mode in enumerate(('W', 'W', 'R'))
    ]
    config = Config(4, 1, 1, order, chunk_size_bytes=2,
                    memory_policy=f'{strategy.victim}-demand' if strategy.reactive else 'lru-demand',
                    ready_prefetch=strategy.reactive and strategy.h2d == 'prefetch')
    result = strategy.run(tasks, config)
    require_valid(tasks, config, result)
    first, overwrite, final = [event for event in result.events if event.lane == 'Compute']
    drops = [event for event in result.events if event.action == 'DROP']
    assert result.voluntary_residency_ends == len(drops) == 2
    assert {event.handle for event in drops} == {'a:0'}
    assert first.end_us <= drops[0].start_us <= overwrite.start_us
    assert drops[1].start_us >= final.end_us
    copies = [event for event in result.events if event.lane == 'D2H']
    if strategy.reactive:
        assert len(copies) == 1
        assert first.end_us <= copies[0].start_us < copies[0].end_us == drops[0].start_us
    else:
        assert not copies

    off = STRATEGIES_BY_POLICY[strategy.base_policy].run(tasks, config)
    require_valid(tasks, config, off)
    assert off.voluntary_residency_ends == 0
    assert not any(event.action == 'DROP' for event in off.events)


def test_reactive_prefetch_queues_all_dirty_voluntary_releases():
    strategy = STRATEGIES_BY_POLICY['lru-prefetch-release-dead']
    tasks = [
        Task('first', 'write', None, (Access('b', 2, 'W'), Access('a', 2, 'W')),
             0, 4e-6, None, ()),
        Task('next', 'overwrite', None, (Access('a', 2, 'W'), Access('b', 2, 'W')),
             0, 4e-6, None, ('first',)),
    ]
    config = Config(4, 1, 1, chunk_size_bytes=2, ready_prefetch=True)
    result = strategy.run(tasks, config)
    require_valid(tasks, config, result)
    copies = sorted((event for event in result.events if event.lane == 'D2H'),
                    key=lambda event: event.start_us)
    assert [event.handle for event in copies] == ['a:0', 'b:0']
    assert copies[0].end_us == copies[1].start_us
    assert result.voluntary_residency_ends == 4
