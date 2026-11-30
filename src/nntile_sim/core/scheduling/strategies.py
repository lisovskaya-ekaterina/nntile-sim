"""Public combinations of independent H2D, victim and D2H choices."""
from dataclasses import dataclass

from ..engine import VICTIM_POLICIES, Simulator
from .lrp import LRP_POLICIES
from .planned_schedule import H2D_PLAN_ORDERS, schedule as schedule_plan


@dataclass(frozen=True)
class Strategies:
    h2d: str
    victim: str
    d2h: str
    sorting: bool = False
    h2d_plan_order: str = "consumer"

    @property
    def reactive(self):
        return self.d2h == 'evict' and self.h2d != 'planned'

    @property
    def policy(self):
        if self.reactive:
            return f'{self.victim}-{self.h2d}'
        if self.d2h == 'evict':
            return f'{self.victim}-planned-{self.h2d_plan_order}-evict'
        name = f'{self.victim}-lrp'
        if self.h2d != 'planned':
            name += f'-{self.h2d}'
        elif self.h2d_plan_order == 'backward':
            name += '-backward'
        return name + ('-sorted' if self.sorting else '')

    def run(self, tasks, config, *, on_eviction=None):
        if self.reactive:
            return Simulator(tasks, config).run()
        return schedule_plan(tasks, config, self.victim, h2d=self.h2d, d2h=self.d2h,
                             h2d_plan_order=self.h2d_plan_order, sorting=self.sorting,
                             on_eviction=on_eviction)


STRATEGIES_BY_POLICY = {}
for victim in VICTIM_POLICIES:
    for h2d in ('demand', 'prefetch'):
        configuration = Strategies(h2d, victim, 'evict')
        STRATEGIES_BY_POLICY[configuration.policy] = configuration

for victim, prefetch, sorting, order in LRP_POLICIES.values():
    configuration = Strategies('prefetch' if prefetch else 'planned', victim, 'lrp', sorting, order)
    STRATEGIES_BY_POLICY[configuration.policy] = configuration

for victim in VICTIM_POLICIES:
    new_configurations = (
        Strategies('demand', victim, 'lrp'),
        Strategies('demand', victim, 'lrp', True),
        *(Strategies('planned', victim, 'evict', h2d_plan_order=order) for order in H2D_PLAN_ORDERS),
    )
    for configuration in new_configurations:
        STRATEGIES_BY_POLICY[configuration.policy] = configuration
