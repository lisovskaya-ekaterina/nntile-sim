"""Historical Global Planner profile composed from independent mechanisms."""
from .bounds import bound_status, bound_tolerance_us, lower_bound_us
from .mrs import EXPECTED_RELEASE
from .partial_prefetch import improve_prefetch
from .prefetch_cleanup import remove_unused_prefetches
from .residency import plan
from .residency_end import ResidencyEnd
from .search import ScheduleSearch, strategy_combinations
from .split_candidates import split_candidates
from .transforms import early_writes, prioritize_consumers
from .writeback import advance_writebacks


def build_branch(tasks, config, diagnostics, stage, variant, **options):
    result = plan(tasks, config, **options)
    lineage = diagnostics.branch(stage, variant, result, **options) if diagnostics is not None else None
    return result, lineage


def consider(search, diagnostics, lineage, stage, variant, candidate, *,
             name=None, before=None, parameters=None, **rules):
    accepted = search.consider(stage, variant, candidate, **rules)
    if accepted and diagnostics is not None:
        diagnostics.accept(lineage, stage, variant, name=name, before=before, after=candidate,
                           parameters=parameters)
    return accepted


def consider_early_writes(tasks, config, search, stage, variant, candidate, diagnostics=None, lineage=None):
    """Compare a plan followed by its early-write transformation."""
    transformed = early_writes(tasks, config, candidate)
    consider(search, diagnostics, lineage, stage, (variant, 'raw'), candidate)
    consider(search, diagnostics, lineage, stage, (variant, 'early_writes'), transformed,
             name='early-writes', before=candidate)


def search_early_writes(tasks, config, search, bound, diagnostics=None):
    if search.reached_bound('early-writes', bound):
        return

    consider_early_writes(tasks, config, search, 'early-writes', 'initial', search.best,
                          diagnostics, diagnostics.winner if diagnostics is not None else None)
    initial_prefetch, lineage = build_branch(
        tasks, config, diagnostics, 'early-writes', 'prefetch-next', skip_overwritten=True,
        demand_order=True, prefetch_next=True, residency_end=ResidencyEnd(release_dead=True))
    consider_early_writes(tasks, config, search, 'early-writes', 'prefetch-next', initial_prefetch,
                          diagnostics, lineage)

    for variant in strategy_combinations(demand_order=(True, False), spill_idle=(False, True),
                                         large_first=(True, False)):
        if search.reached_bound('large-first', bound):
            return
        demand, spill, large = variant.values()
        key = (demand, spill, large)
        candidate, lineage = build_branch(
            tasks, config, diagnostics, 'large-first', key, skip_overwritten=True, demand_order=demand,
            large_first=large, residency_end=ResidencyEnd(release_dead=True, spill_idle=spill))
        consider_early_writes(tasks, config, search, 'large-first', key, candidate, diagnostics, lineage)

    splits = split_candidates(tasks, search.best.events)
    search.report('splits', tuple(splits))
    for split in splits:
        if search.reached_bound('split', bound):
            break
        candidate, lineage = build_branch(
            tasks, config, diagnostics, 'split', split, skip_overwritten=True, demand_order=True,
            large_first=True, residency_end=ResidencyEnd(release_dead=True, split_after=split))
        consider_early_writes(tasks, config, search, 'split', split, candidate, diagnostics, lineage)


def schedule(tasks, config, *, observe=None, diagnostics=None):
    """Run the historical profile, optionally reporting candidate and bound decisions."""
    bound = lower_bound_us(tasks, config)
    initial, lineage = build_branch(tasks, config, diagnostics, 'initial', None)
    search = ScheduleSearch(initial, observe=observe)
    if diagnostics is not None:
        diagnostics.accept(lineage, 'initial', None)
    if not search.reached_bound('initial-writeback', sum(task.duration_us for task in tasks)):
        candidate = advance_writebacks(tasks, config, search.best)
        consider(search, diagnostics, lineage, 'initial-writeback', 'advance_writebacks', candidate,
                 name='advance-writebacks', before=search.best)

    for variant in strategy_combinations(prefer_clean=(False, True), reverse_loads=(False, True)):
        if search.reached_bound('backward', bound):
            break
        key = tuple(variant.values())
        candidate, lineage = build_branch(tasks, config, diagnostics, 'backward', key,
                                          skip_overwritten=True, **variant)
        consider(search, diagnostics, lineage, 'backward', key, advance_writebacks(tasks, config, candidate),
                 name='advance-writebacks', before=candidate)

    if not search.reached_bound('cleanup', bound):
        candidate = remove_unused_prefetches(tasks, config, search.best)
        if candidate is not search.best:
            consider(search, diagnostics, diagnostics.winner if diagnostics is not None else None,
                     'cleanup', 'unused-loads', candidate, name='prefetch-cleanup',
                     before=search.best, accept_ties=True)

    for variant in strategy_combinations(demand_order=(True, False), spill_idle=(False, True)):
        if search.reached_bound('residency', bound):
            break
        demand, spill = variant.values()
        key = (demand, spill)
        candidate, lineage = build_branch(
            tasks, config, diagnostics, 'residency', key, skip_overwritten=True, demand_order=demand,
            residency_end=ResidencyEnd(release_dead=True, spill_idle=spill))
        consider(search, diagnostics, lineage, 'residency', key, advance_writebacks(tasks, config, candidate),
                 name='advance-writebacks', before=candidate)

    search_early_writes(tasks, config, search, bound, diagnostics)

    for variant in strategy_combinations(prefetch_next=(True, False), spill_idle=(True, False)):
        if search.reached_bound('mrs', bound):
            break
        prefetch, spill = variant.values()
        residency_end = ResidencyEnd(release_dead=True, spill_idle=spill,
                                     require_next_pressure=True, smallest_first=spill)
        key = (prefetch, spill)
        candidate, lineage = build_branch(
            tasks, config, diagnostics, 'mrs', key, demand_order=True, skip_overwritten=True,
            victim_policy=EXPECTED_RELEASE, prefetch_next=prefetch, residency_end=residency_end)
        consider_early_writes(tasks, config, search, 'mrs', key, candidate, diagnostics, lineage)

    if not search.reached_bound('prioritize-consumers', bound):
        candidate = prioritize_consumers(tasks, config, search.best)
        consider(search, diagnostics, diagnostics.winner if diagnostics is not None else None,
                 'prioritize-consumers', 'swap', candidate, name='prioritize-consumers', before=search.best)

    reason = 'lower-bound'
    while not search.reached_bound('partial-prefetch', bound):
        edits = []
        candidate = improve_prefetch(tasks, config, search.best, observe=observe,
                                     on_selected=edits.append if diagnostics is not None else None)
        if not consider(search, diagnostics, diagnostics.winner if diagnostics is not None else None,
                        'partial-prefetch', 'pass', candidate, name='improve-prefetch', before=search.best,
                        parameters=edits[-1] if edits else None, minimum_gain_us=1e-6):
            reason = 'no-local-improvement'
            break
    if diagnostics is not None:
        makespan = search.best.makespan_us
        diagnostics.stop = dict(reason=reason, stage='partial-prefetch', lower_bound_us=bound,
                                makespan_us=makespan, tolerance_us=bound_tolerance_us(makespan, bound),
                                bound_gap_us=makespan - bound, bound_status=bound_status(makespan, bound))
    return search.best
