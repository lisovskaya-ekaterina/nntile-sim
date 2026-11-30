import pytest

from nntile_sim.core.engine import Config, Simulator
from nntile_sim.core.reloads import reload_activity
from nntile_sim.core.scheduling.planned_schedule import schedule
from nntile_sim.core.scheduling.residency_end import ResidencyEnd
from nntile_sim.core.scheduling.strategies import BASE_STRATEGIES
from nntile_sim.core.validation import require_valid
from nntile_sim.model import Access, Task


@pytest.mark.parametrize('strategy', BASE_STRATEGIES, ids=lambda s: s.policy)
@pytest.mark.parametrize('initial_access', ['R', 'W'])
def test_explicit_split_after_across_h2d_victim_and_d2h(strategy, initial_access):
    handle = 'data'
    tasks = [
        Task('produce', 'produce', None, (Access(handle, 5, initial_access),), 0, 4e-6, None, ()),
        Task('consume', 'consume', None, (Access(handle, 5, 'R'),), 0, 4e-6, None, ('produce',)),
    ]
    cfg = Config(8, 1, 1, chunk_size_bytes=4,
                 memory_policy=f'{strategy.victim}-demand' if strategy.reactive else 'lru-demand',
                 ready_prefetch=strategy.reactive and strategy.h2d == 'prefetch')

    def run(rule):
        if strategy.reactive:
            result = Simulator(tasks, cfg, residency_end=rule).run()
        else:
            result = schedule(tasks, cfg, strategy.victim, h2d=strategy.h2d, d2h=strategy.d2h,
                              h2d_plan_order=strategy.h2d_plan_order, sorting=strategy.sorting,
                              residency_end=rule)
        require_valid(tasks, cfg, result)
        return result

    unbroken = run(ResidencyEnd(release_dead=True))
    broken = run(ResidencyEnd(release_dead=True, split_after=('produce', handle)))
    producer, consumer = [event for event in broken.events if event.lane == 'Compute']
    drops = [event for event in broken.events if event.action == 'DROP'
             and producer.end_us <= event.start_us <= consumer.start_us]
    assert {event.handle for event in drops} == {'data:0', 'data:1'}
    assert unbroken.voluntary_residency_ends == 2
    assert broken.voluntary_residency_ends == 4
    assert broken.h2d_bytes - unbroken.h2d_bytes == 5
    assert broken.d2h_bytes - unbroken.d2h_bytes == (5 if initial_access == 'W' else 0)
    assert reload_activity(tasks, cfg, unbroken)['reload_bytes'] == 0
    assert reload_activity(tasks, cfg, broken) == dict(
        reload_count=2, reload_bytes=5, spill_reload_count=0, spill_reload_bytes=0,
    )
