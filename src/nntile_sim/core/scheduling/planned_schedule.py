"""Compose H2D, victim selection and D2H timing over a fixed residency plan."""
from dataclasses import dataclass
from functools import partial

from ..engine import VICTIM_POLICIES
from .packing import pack_plan
from .planned_execution import execute
from .residency import plan
from .residency_end import ResidencyEnd, SpillDrops

H2D_PLAN_ORDERS = ("consumer", "backward")
HISTORICAL_VICTIM_POLICIES = ("historical-next-use", "historical-clean-first")
PLAN_VICTIM_POLICIES = (*VICTIM_POLICIES, *HISTORICAL_VICTIM_POLICIES)
ADMISSION_ORDERS = ("original", "reads-first", "reads-first-large")
BACKWARD_INPUT_ORDERS = ("original", "large-first")
SKIP_OVERWRITTEN_MODES = ("auto", "on", "off")


@dataclass(frozen=True)
class LogicalPlanOptions:
    prefetch_next: bool = False
    admission_order: str = "original"
    backward_input_order: str = "original"
    reverse_loads: bool = False
    skip_overwritten: str = "auto"

    def validate(self, *, h2d, order, reactive):
        if type(self.prefetch_next) is not bool or type(self.reverse_loads) is not bool:
            raise ValueError("prefetch_next и reverse_loads должны быть логическими значениями")
        if self.admission_order not in ADMISSION_ORDERS:
            raise ValueError("Неизвестный порядок допуска рабочего набора")
        if self.backward_input_order not in BACKWARD_INPUT_ORDERS:
            raise ValueError("Неизвестный порядок входов обратного прохода")
        if self.skip_overwritten not in SKIP_OVERWRITTEN_MODES:
            raise ValueError("skip_overwritten должен быть auto, on или off")
        if reactive and self != LogicalPlanOptions():
            raise ValueError("Реактивный симулятор принимает решения во время исполнения и не строит логический план")
        if self.prefetch_next and h2d != "planned":
            raise ValueError("Ранний допуск следующей задачи требует плановой H2D: иначе его загрузки попадают "
                             "в префикс текущей задачи и могут нарушить условия запуска H2D")
        if order == "backward":
            if self.admission_order != "original":
                raise ValueError("Порядок допуска рабочего набора применяется при генерации в порядке потребления")
        elif self.backward_input_order != "original" or self.reverse_loads:
            raise ValueError("Порядок и разворот входов применяются при обратном проходе")

    def build_kwargs(self, order):
        return dict(
            demand_order=order == "consumer",
            sort_demand_admissions=self.admission_order != "original",
            large_first=(self.admission_order == "reads-first-large" if order == "consumer"
                         else self.backward_input_order == "large-first"),
            reverse_loads=self.reverse_loads,
            skip_overwritten=self.skip_overwritten != "off",
            prefetch_next=self.prefetch_next,
        )

    def policy_suffix(self):
        parts = []
        if self.prefetch_next:
            parts.append("prefetch-next")
        if self.admission_order != "original":
            parts.append(f"admit-{self.admission_order}")
        if self.backward_input_order != "original":
            parts.append(f"inputs-{self.backward_input_order}")
        if self.reverse_loads:
            parts.append("reverse-loads")
        if self.skip_overwritten != "auto":
            parts.append(f"skip-overwritten-{self.skip_overwritten}")
        return "".join(f"-{part}" for part in parts)


def at_production(version):
    return "compute_end", version[1]


def at_eviction(version):
    return "drop", version


D2H_TRIGGERS = {"lrp": at_production, "evict": at_eviction}


def validate_plan_executor(executor, *, h2d, d2h):
    if executor == "pack":
        if h2d != "planned":
            raise ValueError("Pack укладывает готовый поток операций и требует плановой H2D")
        if d2h != "plan":
            raise ValueError("Pack исполняет D2H по порядку плана и не поддерживает триггеры FIFO")
    elif executor == "fifo":
        if d2h not in D2H_TRIGGERS:
            raise ValueError("FIFO требует триггер D2H: при вытеснении или при готовности версии (LRP)")
    else:
        raise ValueError(f"Unknown plan executor: {executor}")


def schedule(tasks, config, victim, *, h2d, d2h, h2d_plan_order="consumer", sorting=False,
             on_eviction=None, residency_end=ResidencyEnd(), logical_plan=LogicalPlanOptions(), executor="fifo"):
    if victim not in PLAN_VICTIM_POLICIES:
        raise ValueError(f'Unknown victim policy: {victim}')
    if h2d not in ("demand", "prefetch", "planned"):
        raise ValueError(f'Unknown H2D strategy: {h2d}')
    validate_plan_executor(executor, h2d=h2d, d2h=d2h)
    if h2d_plan_order not in H2D_PLAN_ORDERS or (h2d != "planned" and h2d_plan_order != "consumer"):
        raise ValueError(f'Invalid H2D plan order: {h2d_plan_order}')
    if sorting and d2h != "lrp":
        raise ValueError('Sorting requires a D2H plan')
    logical_plan.validate(h2d=h2d, order=h2d_plan_order, reactive=False)
    voluntary_ends = 0

    spill_drops = SpillDrops() if residency_end.spill_idle else None

    def record_drop(handle, reason):
        nonlocal voluntary_ends
        if reason is not None:
            voluntary_ends += 1
        if spill_drops is not None:
            spill_drops.record(handle, reason)

    run_plan = pack_plan
    if executor == "fifo":
        run_plan = partial(execute, h2d_strategy=h2d, writeback_trigger=D2H_TRIGGERS[d2h])
    baseline = plan(tasks, config, victim_policy=None if victim in HISTORICAL_VICTIM_POLICIES else victim,
                    prefer_clean=victim == "historical-clean-first", execute=run_plan,
                    on_eviction=on_eviction, residency_end=residency_end,
                    on_drop=record_drop if residency_end.release_dead else None,
                    **logical_plan.build_kwargs(h2d_plan_order))
    baseline.voluntary_residency_ends = voluntary_ends
    if spill_drops is not None:
        baseline.spill_drops = spill_drops.marked
    if sorting:
        from .lrp_sorting import sort_transfers
        return sort_transfers(tasks, config, baseline, ready_prefetch=h2d == "prefetch",
                              demand_only=h2d == "demand")
    return baseline
