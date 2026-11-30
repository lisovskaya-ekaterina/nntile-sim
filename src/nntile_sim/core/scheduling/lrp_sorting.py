"""Apply the Global Planner transfer passes to a fixed LRP residency plan."""
from bisect import bisect_right
from collections import defaultdict
from dataclasses import dataclass, replace

from ...chunks import split_into_chunks
from ..engine import Event, SimulationError
from ..validation import require_valid
from .packing import event_order
from .transforms import early_writes, prioritize_consumers
from .writeback import advance_writebacks


@dataclass(frozen=True)
class TaggedEvent(Event):
    index: int


class FixedPlan:
    def __init__(self, tasks, config, events):
        self.jobs = {t.job_id: t for t in tasks}
        widths = dict(config.chunk_sizes_by_handle or ())
        sizes = {a.handle: a.size_bytes for t in tasks for a in t.accesses}
        keys = {h: [f'{h}:{chunk.index}' for chunk in split_into_chunks(
            h, size, widths.get(h, config.chunk_size_bytes or size))]
            for h, size in sizes.items()}
        self.touched = {t.job_id: tuple(dict.fromkeys(
            key for a in t.accesses for key in keys[a.handle])) for t in tasks}
        self.writes = {t.job_id: {a.handle for a in t.accesses if a.writes_value}
                       for t in tasks}
        self.indices = {event.index for event in events}
        self.signature = self.diagnose(events)[0]

    def diagnose(self, events):
        """Find visit boundaries, version producers and consumers on the candidate."""
        chain = defaultdict(list)
        writes = defaultdict(list)
        compute_ends = {}
        pending_load = {}
        load_releases = []
        drops, computes, d2hs = [], [], []
        for event in sorted(events, key=event_order):
            if event.lane == 'Compute':
                job = event.job_id
                computes.append(event.index)
                compute_ends[job] = event.end_us
                for handle in self.writes[job]:
                    writes[handle].append((event.end_us, job))
                for key in self.touched[job]:
                    chain[key].append(event.index)
                    load = pending_load.pop(key, None)
                    if load is not None:
                        load_releases.append((load.start_us, job))
            elif event.lane == 'D2H':
                d2hs.append(event)
            else:
                chain[event.handle].append(event.index)
                if event.action == 'LOAD':
                    pending_load[event.handle] = event
                elif event.action == 'DROP':
                    drops.append(event.index)
                    pending_load.pop(event.handle, None)

        versions = {}
        for event in d2hs:
            producers = writes[event.handle.rsplit(':', 1)[0]]
            pos = bisect_right(producers, event.start_us, key=lambda item: item[0])
            versions[event.index] = producers[pos-1][1] if pos else None
        signature = (computes, chain, drops, versions)
        return signature, load_releases, compute_ends, pending_load

    def accepts(self, events, ready_prefetch, demand_only=False):
        if len(events) != len(self.indices) or {event.index for event in events} != self.indices:
            return False
        signature, load_releases, compute_ends, pending_load = self.diagnose(events)
        if signature != self.signature or pending_load:
            return False
        if demand_only:
            previous_end = 0.0
            release = {}
            for event in events:
                if event.lane == 'Compute':
                    release[event.job_id] = previous_end
                    previous_end = event.end_us
            if any(start < release[consumer] for start, consumer in load_releases):
                return False
        if ready_prefetch:
            for start, consumer in load_releases:
                if any(start < compute_ends[dep] for dep in self.jobs[consumer].depends_on
                       if dep in compute_ends):
                    return False
        return True


def sort_transfers(tasks, config, baseline, *, ready_prefetch, demand_only=False):
    tagged = [TaggedEvent(**vars(event), index=i) for i, event in enumerate(baseline.events)]
    plan = FixedPlan(tasks, config, tagged)
    best = replace(baseline, events=tagged)
    passes = []
    for move in (prioritize_consumers, advance_writebacks, early_writes):
        try:
            candidate = move(tasks, config, best)
            if not candidate.makespan_us < best.makespan_us - 1e-6:
                continue
            if not plan.accepts(candidate.events, ready_prefetch, demand_only):
                continue
            require_valid(tasks, config, candidate)
        except SimulationError:
            continue
        best = candidate
        passes.append(move.__name__)
    if not passes:
        return baseline
    events = [replace(baseline.events[e.index], start_us=e.start_us, end_us=e.end_us,
                      used_bytes_after=e.used_bytes_after) for e in best.events]
    return replace(best, events=events, sorting_passes=tuple(passes),
                   voluntary_residency_ends=baseline.voluntary_residency_ends,
                   spill_drops=baseline.spill_drops)
