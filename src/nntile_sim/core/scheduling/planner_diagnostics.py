"""Lineage of the winning Global Planner schedule and its constructor replay."""
from dataclasses import asdict, dataclass, replace
from hashlib import sha256
import json

from .residency_end import ResidencyEnd


def journal_sha256(events):
    digest = sha256()
    for event in events:
        line = json.dumps(vars(event), separators=(',', ':'), sort_keys=True).encode()
        digest.update(line + b'\n')
    return digest.hexdigest()


@dataclass(frozen=True)
class Lineage:
    stage: str
    variant: object
    base_makespan_us: float
    configuration: dict
    residency: dict
    passes: tuple = ()


class PlannerDiagnostics:
    """Track only the lineage of the current winner."""

    def __init__(self):
        self.winner = None
        self.found_at = None
        self.stop = None

    def branch(self, stage, variant, result, *, demand_order=False, large_first=False,
               reverse_loads=False, prefer_clean=False, skip_overwritten=False,
               prefetch_next=False, victim_policy=None, residency_end=ResidencyEnd()):
        victim = victim_policy or ('historical-clean-first' if prefer_clean else 'historical-next-use')
        residency_mode = 'off'
        if residency_end.release_dead:
            residency_mode = 'release-dead'
            if residency_end.spill_idle:
                residency_mode = 'spill-idle-pressure' if residency_end.require_next_pressure else 'spill-idle'
        options = dict(kind='strategies', executor='pack', h2d='planned', d2h='plan',
                       victim=victim, h2d_plan_order='consumer' if demand_order else 'backward',
                       residency_end=residency_mode, prefetch_next=prefetch_next,
                       skip_overwritten='on' if skip_overwritten else 'off')
        if demand_order:
            options['admission_order'] = 'reads-first-large' if large_first else 'reads-first'
        else:
            options['backward_input_order'] = 'large-first' if large_first else 'original'
            options['reverse_loads'] = reverse_loads
        return Lineage(stage, variant, result.makespan_us, options, asdict(residency_end))

    def accept(self, lineage, stage, variant, *, name=None, before=None, after=None, parameters=None):
        if name is not None and before is not after:
            acceptance = dict(allow_equal=name == 'prefetch-cleanup',
                              minimum_gain_us=1e-6 if name == 'improve-prefetch' else 0)
            step = dict(name=name, stage=stage, parameters=parameters or {}, acceptance=acceptance,
                        before_us=before.makespan_us, after_us=after.makespan_us)
            lineage = replace(lineage, passes=(*lineage.passes, step))
        self.winner = lineage
        self.found_at = dict(stage=stage, variant=variant)

    def report(self, trace, config, result):
        lineage = self.winner
        options = dict(lineage.configuration, passes=[step['name'] for step in lineage.passes])
        missing = []
        if lineage.residency['split_after'] is not None:
            missing.append('Конструктор не принимает Split After — пару задачи и handle.')
        if lineage.residency['spill_idle'] and lineage.residency['smallest_first'] != lineage.residency['require_next_pressure']:
            missing.append('Конструктор связывает порядок завершения резидентности с проверкой давления памяти.')
        if config.custom_order is not None:
            missing.append('Конструктор не принимает пользовательский список задач Compute.')
        if config.chunk_sizes_by_handle or config.chunk_size_bytes is None:
            missing.append('Конструктор требует единый явно заданный размер чанка.')
        request = dict(trace=trace, compute_order=config.compute_order,
                       capacity_mib=config.capacity_bytes / 2**20,
                       chunk_mib=config.chunk_size_bytes / 2**20 if config.chunk_size_bytes is not None else None,
                       h2d_gbps=config.h2d_bytes_per_us / 1000, d2h_gbps=config.d2h_bytes_per_us / 1000,
                       configurations=[options])
        return dict(
            source=dict(compute_order=config.compute_order, **lineage.configuration,
                        residency_options=lineage.residency, makespan_us=lineage.base_makespan_us,
                        stage=lineage.stage, variant=lineage.variant),
            passes=lineage.passes, found_at=self.found_at, stop=self.stop,
            replay=dict(request=request, missing=missing, status='unsupported' if missing else 'pending',
                        makespan_us=result.makespan_us, journal_sha256=journal_sha256(result.events)),
        )
