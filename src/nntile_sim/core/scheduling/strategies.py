"""Public combinations of independent H2D, victim and D2H choices."""
from dataclasses import dataclass, replace

from ..engine import VICTIM_POLICIES, Simulator
from .lrp import LRP_POLICIES
from .residency_end import ResidencyEnd
from .schedule_passes import PASSES, run_passes
from .planned_schedule import HISTORICAL_VICTIM_POLICIES, H2D_PLAN_ORDERS, LogicalPlanOptions
from .planned_schedule import schedule as schedule_plan
from .planned_schedule import validate_plan_executor


EXECUTORS = ("auto", "reactive", "fifo", "pack")


RESIDENCY_END_MODES = {
    'off': ResidencyEnd(),
    'release-dead': ResidencyEnd(release_dead=True),
    'spill-idle': ResidencyEnd(release_dead=True, spill_idle=True),
    'spill-idle-pressure': ResidencyEnd(release_dead=True, spill_idle=True,
                                        require_next_pressure=True, smallest_first=True),
}


@dataclass(frozen=True)
class Strategies:
    h2d: str
    victim: str
    d2h: str
    sorting: bool = False
    h2d_plan_order: str = "consumer"
    residency_end_mode: str = 'off'
    logical_plan: LogicalPlanOptions = LogicalPlanOptions()
    executor: str = "auto"
    passes: tuple[str, ...] = ()

    def __post_init__(self):
        if self.executor not in EXECUTORS:
            raise ValueError("Неизвестный исполнитель")
        if any(not isinstance(name, str) or name not in PASSES for name in self.passes):
            raise ValueError("Неизвестное преобразование расписания")
        if self.reactive:
            if self.h2d not in ("demand", "prefetch") or self.d2h != "evict":
                raise ValueError("Реактивный симулятор решает, когда загрузить и вытеснить чанк, во время "
                                 "исполнения. Ему нужны H2D по требованию и D2H при вытеснении")
            if self.victim in HISTORICAL_VICTIM_POLICIES:
                raise ValueError("Историческая политика использует дедлайн логического запроса, "
                                 "которого нет у реактивного симулятора")
        else:
            validate_plan_executor(self.effective_executor, h2d=self.h2d, d2h=self.d2h)
        self.logical_plan.validate(h2d=self.h2d, order=self.h2d_plan_order, reactive=self.reactive)

    @property
    def release_dead(self):
        return RESIDENCY_END_MODES[self.residency_end_mode].release_dead

    @property
    def effective_executor(self):
        if self.executor != "auto":
            return self.executor
        return "reactive" if self.d2h == "evict" and self.h2d != "planned" else "fifo"

    @property
    def reactive(self):
        return self.effective_executor == "reactive"

    @property
    def policy(self):
        suffix = f'-{self.residency_end_mode}' if self.residency_end_mode != 'off' else ''
        passes = '--passes--' + '--'.join(self.passes) if self.passes else ''
        return self.base_policy + suffix + self.logical_plan.policy_suffix() + passes

    @property
    def base_policy(self):
        if self.reactive:
            return f'{self.victim}-{self.h2d}'
        if self.effective_executor == "pack":
            return f'{self.victim}-planned-{self.h2d_plan_order}-pack'
        if self.d2h == 'evict':
            if self.h2d == "planned":
                return f'{self.victim}-planned-{self.h2d_plan_order}-evict'
            return f'{self.victim}-{self.h2d}-fifo-evict'
        name = f'{self.victim}-lrp'
        if self.h2d != 'planned':
            name += f'-{self.h2d}'
        elif self.h2d_plan_order == 'backward':
            name += '-backward'
        return name + ('-sorted' if self.sorting else '')

    def run(self, tasks, config, *, on_eviction=None):
        residency_end = RESIDENCY_END_MODES[self.residency_end_mode]
        if self.reactive:
            baseline = Simulator(tasks, config, residency_end=residency_end).run()
        else:
            baseline = schedule_plan(tasks, config, self.victim, h2d=self.h2d, d2h=self.d2h,
                                     h2d_plan_order=self.h2d_plan_order, sorting=self.sorting,
                                     on_eviction=on_eviction, residency_end=residency_end,
                                     logical_plan=self.logical_plan, executor=self.effective_executor)
        if not self.passes:
            return baseline
        result, decisions = run_passes(tasks, config, baseline, self.passes, h2d=self.h2d, d2h=self.d2h)
        return replace(result, pass_log=decisions)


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


BASE_STRATEGIES = tuple(STRATEGIES_BY_POLICY.values())
for mode in RESIDENCY_END_MODES:
    if mode == 'off':
        continue
    for configuration in BASE_STRATEGIES:
        variant = replace(configuration, residency_end_mode=mode)
        STRATEGIES_BY_POLICY[variant.policy] = variant
