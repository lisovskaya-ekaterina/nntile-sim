"""Schedule configurations that enqueue necessary D2H at production time."""
from ..engine import VICTIM_POLICIES
from .mrs import EXPECTED_RELEASE
from .planned_schedule import H2D_PLAN_ORDERS, schedule as schedule_plan


LRP_VICTIMS = VICTIM_POLICIES

LRP_POLICIES = {
    'lru-lrp': ('lru', False, False, 'consumer'),
    'belady-lrp': ('belady', False, False, 'consumer'),
    'lru-lrp-prefetch': ('lru', True, False, 'consumer'),
    'belady-lrp-prefetch': ('belady', True, False, 'consumer'),
    'lru-lrp-sorted': ('lru', False, True, 'consumer'),
    'belady-lrp-sorted': ('belady', False, True, 'consumer'),
    'lru-lrp-prefetch-sorted': ('lru', True, True, 'consumer'),
    'belady-lrp-prefetch-sorted': ('belady', True, True, 'consumer'),
    f'{EXPECTED_RELEASE}-lrp': (EXPECTED_RELEASE, False, False, 'consumer'),
    f'{EXPECTED_RELEASE}-lrp-prefetch': (EXPECTED_RELEASE, True, False, 'consumer'),
    f'{EXPECTED_RELEASE}-lrp-sorted': (EXPECTED_RELEASE, False, True, 'consumer'),
    f'{EXPECTED_RELEASE}-lrp-prefetch-sorted': (EXPECTED_RELEASE, True, True, 'consumer'),
    **{
        f'{victim}-lrp-backward{"-sorted" if sorting else ""}': (victim, False, sorting, "backward")
        for victim in LRP_VICTIMS for sorting in (False, True)
    },
}


def schedule(tasks, config, victim_policy, ready_prefetch=False, sorting=False,
             h2d_plan_order="consumer", *, on_eviction=None):
    return schedule_plan(tasks, config, victim_policy,
                         h2d="prefetch" if ready_prefetch else "planned",
                         h2d_plan_order=h2d_plan_order, d2h="lrp", sorting=sorting,
                         on_eviction=on_eviction)
