"""Compose H2D, victim selection and D2H timing over a fixed residency plan."""
from functools import partial

from ..engine import VICTIM_POLICIES
from .planned_execution import execute
from .residency import plan
from .residency_end import ResidencyEnd, SpillDrops

H2D_PLAN_ORDERS = ("consumer", "backward")


def at_production(version):
    return "compute_end", version[1]


def at_eviction(version):
    return "drop", version


D2H_TRIGGERS = {"lrp": at_production, "evict": at_eviction}


def schedule(tasks, config, victim, *, h2d, d2h, h2d_plan_order="consumer", sorting=False,
             on_eviction=None, residency_end=ResidencyEnd()):
    if victim not in VICTIM_POLICIES:
        raise ValueError(f'Unknown victim policy: {victim}')
    if h2d not in ("demand", "prefetch", "planned") or d2h not in D2H_TRIGGERS:
        raise ValueError(f'Unknown H2D/D2H strategies: {h2d}/{d2h}')
    if h2d_plan_order not in H2D_PLAN_ORDERS or (h2d != "planned" and h2d_plan_order != "consumer"):
        raise ValueError(f'Invalid H2D plan order: {h2d_plan_order}')
    if sorting and d2h != "lrp":
        raise ValueError('Sorting requires a D2H plan')
    voluntary_ends = 0

    spill_drops = SpillDrops() if residency_end.spill_idle else None

    def record_drop(handle, reason):
        nonlocal voluntary_ends
        if reason is not None:
            voluntary_ends += 1
        if spill_drops is not None:
            spill_drops.record(handle, reason)

    baseline = plan(tasks, config, demand_order=h2d_plan_order == "consumer", skip_overwritten=True,
                    sort_demand_admissions=False, victim_policy=victim,
                    execute=partial(execute, h2d_strategy=h2d, writeback_trigger=D2H_TRIGGERS[d2h]),
                    on_eviction=on_eviction, residency_end=residency_end, on_drop=record_drop if residency_end.release_dead else None)
    baseline.voluntary_residency_ends = voluntary_ends
    if spill_drops is not None:
        baseline.spill_drops = spill_drops.marked
    if sorting:
        from .lrp_sorting import sort_transfers
        return sort_transfers(tasks, config, baseline, ready_prefetch=h2d == "prefetch",
                              demand_only=h2d == "demand")
    return baseline
