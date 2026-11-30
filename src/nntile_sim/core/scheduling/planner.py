"""Historical Global Planner profile composed from independent mechanisms."""
from .bounds import lower_bound_us
from .mrs import EXPECTED_RELEASE
from .partial_prefetch import improve_prefetch
from .prefetch_cleanup import remove_unused_prefetches
from .residency import plan
from .residency_end import ResidencyEnd
from .search import ScheduleSearch, strategy_combinations
from .split_candidates import split_candidates
from .transforms import early_writes, prioritize_consumers
from .writeback import advance_writebacks


def consider_early_writes(tasks, config, search, stage, variant, candidate):
    """Compare a plan followed by its early-write transformation."""
    transformed = early_writes(tasks, config, candidate)
    search.consider(stage, (variant, 'raw'), candidate)
    search.consider(stage, (variant, 'early_writes'), transformed)


def search_early_writes(tasks, config, search, bound):
    if search.reached_bound('early-writes', bound):
        return

    consider_early_writes(tasks, config, search, 'early-writes', 'initial', search.best)
    initial_prefetch = plan(tasks, config, skip_overwritten=True, demand_order=True,
                            prefetch_next=True, residency_end=ResidencyEnd(release_dead=True))
    consider_early_writes(tasks, config, search, 'early-writes', 'prefetch-next', initial_prefetch)

    for variant in strategy_combinations(demand_order=(True, False), spill_idle=(False, True),
                                         large_first=(True, False)):
        if search.reached_bound('large-first', bound):
            return
        demand, spill, large = variant.values()
        candidate = plan(tasks, config, skip_overwritten=True, demand_order=demand, large_first=large,
                         residency_end=ResidencyEnd(release_dead=True, spill_idle=spill))
        consider_early_writes(tasks, config, search, 'large-first', (demand, spill, large), candidate)

    splits = split_candidates(tasks, search.best.events)
    search.report('splits', tuple(splits))
    for split in splits:
        if search.reached_bound('split', bound):
            break
        candidate = plan(tasks, config, skip_overwritten=True, demand_order=True, large_first=True,
                         residency_end=ResidencyEnd(release_dead=True, split_after=split))
        consider_early_writes(tasks, config, search, 'split', split, candidate)


def schedule(tasks, config, *, observe=None):
    """Run the historical profile, optionally reporting candidate and bound decisions."""
    bound = lower_bound_us(tasks, config)
    search = ScheduleSearch(plan(tasks, config), observe=observe)
    if not search.reached_bound('initial-writeback', sum(task.duration_us for task in tasks)):
        candidate = advance_writebacks(tasks, config, search.best)
        search.consider('initial-writeback', 'advance_writebacks', candidate)

    for variant in strategy_combinations(prefer_clean=(False, True), reverse_loads=(False, True)):
        if search.reached_bound('backward', bound):
            break
        candidate = plan(tasks, config, skip_overwritten=True, **variant)
        search.consider('backward', tuple(variant.values()), advance_writebacks(tasks, config, candidate))

    if not search.reached_bound('cleanup', lower_bound_us(tasks, config)):
        candidate = remove_unused_prefetches(tasks, config, search.best)
        if candidate is not search.best:
            search.consider('cleanup', 'unused-loads', candidate, accept_ties=True)

    bound = lower_bound_us(tasks, config)
    for variant in strategy_combinations(demand_order=(True, False), spill_idle=(False, True)):
        if search.reached_bound('residency', bound):
            break
        demand, spill = variant.values()
        candidate = plan(tasks, config, skip_overwritten=True, demand_order=demand,
                         residency_end=ResidencyEnd(release_dead=True, spill_idle=spill))
        search.consider('residency', (demand, spill), advance_writebacks(tasks, config, candidate))

    search_early_writes(tasks, config, search, lower_bound_us(tasks, config))

    bound = lower_bound_us(tasks, config)
    for variant in strategy_combinations(prefetch_next=(True, False), spill_idle=(True, False)):
        if search.reached_bound('mrs', bound):
            break
        prefetch, spill = variant.values()
        residency_end = ResidencyEnd(release_dead=True, spill_idle=spill,
                                     require_next_pressure=True, smallest_first=spill)
        candidate = plan(tasks, config, demand_order=True, skip_overwritten=True,
                         victim_policy=EXPECTED_RELEASE, prefetch_next=prefetch,
                         residency_end=residency_end)
        consider_early_writes(tasks, config, search, 'mrs', (prefetch, spill), candidate)

    if not search.reached_bound('prioritize-consumers', bound):
        candidate = prioritize_consumers(tasks, config, search.best)
        search.consider('prioritize-consumers', 'swap', candidate)

    while not search.reached_bound('partial-prefetch', bound):
        candidate = improve_prefetch(tasks, config, search.best, observe=observe)
        if not search.consider('partial-prefetch', 'pass', candidate, minimum_gain_us=1e-6):
            break
    return search.best
