"""Try partial prefetch across the longest Compute wait."""
from bisect import bisect_left
from collections import defaultdict
from dataclasses import dataclass
from types import MappingProxyType
from typing import Mapping

from ...chunks import split_into_chunks
from ..engine import Event, SimulationError
from ..validation import require_valid
from .packing import event_order, pack
from .search import ScheduleSearch


@dataclass(frozen=True)
class PrefetchCandidate:
    limit: int
    operations: tuple[Event, ...]
    reservations: Mapping[str, int]
    description: dict | None = None


def prefetch_candidates(tasks, cfg, original, *, describe=False):
    """Yield the historical prefetch edits in increasing prefix size."""
    jobs = {task.job_id: task for task in tasks}
    sizes = {a.handle: a.size_bytes for t in tasks for a in t.accesses}
    widths = dict(cfg.chunk_sizes_by_handle or ())
    chunks = {h: split_into_chunks(h, size, widths.get(h, cfg.chunk_size_bytes or size)) for h, size in sizes.items()}
    payload = {f'{h}:{c.index}': c.size_bytes for h, group in chunks.items() for c in group}
    reservations = MappingProxyType({key: chunks[key.rsplit(':', 1)[0]][0].reserved_bytes
                                     for key in payload})
    ops = sorted(original.events, key=event_order)
    computes = [e for e in ops if e.lane == 'Compute']
    if len(computes) < 2:
        return
    prior, target = max(zip(computes, computes[1:]), key=lambda pair: pair[1].start_us - pair[0].end_us)
    if target.start_us <= prior.end_us + 1e-6:
        return
    anchor = ops.index(prior)
    deadline = ops.index(target)
    required = {a.handle for a in jobs[target.job_id].accesses if a.reads_previous_value}

    uses = defaultdict(list)
    resident = set()
    dirty = set()
    for i, event in enumerate(ops):
        if event.lane == 'Compute':
            for a in jobs[event.job_id].accesses:
                for c in chunks[a.handle]:
                    key = f'{a.handle}:{c.index}'
                    uses[key].append(i)
                    if i < anchor and a.writes_value:
                        dirty.add(key)
        else:
            key = event.handle
            uses[key].append(i)
            if i < anchor:
                if event.action in ('LOAD', 'ALLOC'):
                    resident.add(key)
                elif event.action == 'DROP':
                    resident.discard(key)
                    dirty.discard(key)
                elif event.action == 'UNLOAD':
                    dirty.discard(key)

    victims = defaultdict(list)
    for key in resident:
        future = bisect_left(uses[key], anchor)
        if future == len(uses[key]):
            continue
        next_op = uses[key][future]
        if next_op > deadline and key.rsplit(':', 1)[0] not in required:
            priority = (ops[next_op].action != 'DROP', key in dirty, -next_op, key)
            victims[reservations[key]].append(priority)
    for group in victims.values():
        group.sort(reverse=True)
    loads = []
    for i in range(anchor, deadline):
        e = ops[i]
        if e.action == 'LOAD' and e.handle not in resident and e.handle.rsplit(':', 1)[0] in required:
            if uses[e.handle][bisect_left(uses[e.handle], anchor)] == i:
                group = victims[reservations[e.handle]]
                if group:
                    loads.append((i, group.pop()))

    if not loads:
        return
    # Sample fractions of the eligible loads in their original order.
    for limit in sorted({max(1, len(loads) * n // 4) for n in (1, 2, 3, 4)}):
        advance = []
        insert = defaultdict(list)
        omit = set()
        moves = []
        for i, (reload, modified, negative_next, victim) in loads[:limit]:
            if describe:
                next_op = ops[-negative_next]
                moves.append(dict(load=ops[i].handle, load_index=i, drop=victim,
                                  writeback=bool(reload and modified), reload=bool(reload),
                                  next_operation_index=-negative_next, next_action=next_op.action,
                                  next_job_id=next_op.job_id))
            # Drop-only victims never need their contents again in this residency.
            if reload and modified:
                advance.append(Event('D2H', 'UNLOAD', victim, None, 0, payload[victim] / cfg.d2h_bytes_per_us, 0))
            advance.extend([Event('Memory', 'DROP', victim, None, 0, 0, 0), ops[i]])
            omit.add(i)
            if reload:
                insert[-negative_next].append(Event('H2D', 'LOAD', victim, None, 0, payload[victim] / cfg.h2d_bytes_per_us, 0))
            else:
                omit.add(-negative_next)
        insert[anchor].extend(advance)
        stream = []
        for i, event in enumerate(ops):
            stream.extend(insert[i])
            if i not in omit:
                stream.append(event)
        description = (dict(limit=limit, anchor_job_id=prior.job_id, target_job_id=target.job_id,
                            anchor_index=anchor, target_index=deadline, gap_us=target.start_us-prior.end_us, moves=moves)
                       if describe else None)
        yield PrefetchCandidate(limit, tuple(stream), reservations, description)


def apply_prefetch_candidate(tasks, cfg, candidate):
    """Time the candidate's operations, or return None over capacity."""
    balance = 0
    for event in candidate.operations:
        if event.action in ('LOAD', 'ALLOC', 'DROP'):
            size = candidate.reservations[event.handle]
            balance += -size if event.action == 'DROP' else size
            if balance > cfg.capacity_bytes:
                return None
    return pack(tasks, cfg, candidate.operations)


def improve_prefetch(tasks, cfg, original, *, observe=None, admissible=None, on_invalid=None, on_selected=None):
    """Choose the fastest valid one-pass partial-prefetch result."""
    search = ScheduleSearch(original, observe=observe)

    def valid(candidate):
        try:
            require_valid(tasks, cfg, candidate)
        except SimulationError as exc:
            if on_invalid is not None:
                on_invalid(('invalid-schedule', str(exc)))
            return False
        return admissible(candidate) if admissible is not None else True

    for edit in prefetch_candidates(tasks, cfg, original, describe=on_selected is not None):
        candidate = apply_prefetch_candidate(tasks, cfg, edit)
        if candidate is None:
            search.report('rejected', 'partial-prefetch', edit.limit, 'capacity')
            continue
        accepted = search.consider('partial-prefetch', edit.limit, candidate, minimum_gain_us=1e-6,
                                   admissible=valid)
        if accepted and on_selected is not None:
            on_selected(edit.description)
    return search.best
