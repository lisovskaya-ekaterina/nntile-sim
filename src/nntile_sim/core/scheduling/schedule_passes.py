"""Run independent, validated transformations after the selected executor."""
from bisect import bisect_left
from collections import defaultdict
from dataclasses import replace

from ..engine import SimulationError
from ..validation import EPS, require_valid
from .packing import event_order
from .partial_prefetch import improve_prefetch
from .prefetch_cleanup import remove_unused_prefetches
from .search import improves
from .transforms import consumer_priority_candidate, early_writes
from .writeback import advance_writebacks_candidate

PASSES = {
    'advance-writebacks': advance_writebacks_candidate,
    'early-writes': early_writes,
    'prioritize-consumers': consumer_priority_candidate,
    'prefetch-cleanup': remove_unused_prefetches,
    'improve-prefetch': improve_prefetch,
}
RESIDENCY_PASSES = frozenset(('prefetch-cleanup', 'improve-prefetch'))


def h2d_constraint(tasks, events, h2d):
    if h2d == 'planned':
        return None

    jobs = {task.job_id: task for task in tasks}
    computes = [event for event in events if event.lane == 'Compute']
    starts = [event.start_us for event in computes]
    ends = {event.job_id: event.end_us for event in computes}
    reads = defaultdict(list)
    writes = defaultdict(list)
    ready = {}
    for i, event in enumerate(computes):
        task = jobs[event.job_id]
        ready[i] = max((ends[dep] for dep in task.depends_on if dep in ends), default=0.0)
        for access in task.accesses:
            if access.reads_previous_value:
                reads[access.handle].append(i)
            if access.writes_value:
                writes[access.handle].append(i)

    for event in events:
        if event.lane != 'H2D':
            continue
        handle = event.handle.rsplit(':', 1)[0]
        head = bisect_left(starts, event.start_us)
        readers = reads[handle]
        first = bisect_left(readers, head)
        if h2d == 'demand':
            previous_end = computes[head - 1].end_us if head else 0.0
            if (first == len(readers) or readers[first] != head
                    or event.start_us + EPS < previous_end):
                return 'h2d-demand', f'H2D для {event.handle} должна ждать запроса текущей задачи'
        else:
            writers = writes[handle]
            next_writer = bisect_left(writers, head)
            last_reader = writers[next_writer] if next_writer < len(writers) else len(computes)
            # A ready reader of the same version can justify this prefetch even
            # when a different task consumes the transfer first.
            stop = bisect_left(readers, last_reader + 1, lo=first)
            if not any(ready[readers[i]] <= event.start_us + EPS for i in range(first, stop)):
                return 'h2d-readiness', f'Для H2D {event.handle} ещё нет готового потребителя этой версии'
    return None


def lrp_requests(tasks, events):
    writes = {task.job_id: {access.handle for access in task.accesses if access.writes_value}
              for task in tasks}
    producer = {}
    requests = []
    index = 0
    for event in events:
        if event.lane == 'Compute':
            for handle in writes[event.job_id]:
                producer[handle] = index
            index += 1
        elif event.lane == 'D2H':
            handle, chunk = event.handle.rsplit(':', 1)
            requests.append((producer.get(handle, -1), handle, int(chunk)))
    return requests


def d2h_constraint(tasks, events, d2h, baseline):
    if d2h == 'evict':
        pending = {}
        for event in events:
            if event.lane == 'D2H':
                if event.handle in pending:
                    return 'd2h-eviction', f'Повторная D2H для {event.handle} до вытеснения'
                pending[event.handle] = event.end_us
            elif event.action == 'DROP' and event.handle in pending:
                if abs(event.start_us - pending.pop(event.handle)) > EPS:
                    return 'd2h-eviction', f'D2H для {event.handle} должна завершиться при вытеснении'
        if pending:
            return 'd2h-eviction', 'У D2H при вытеснении отсутствует завершающий DROP'
    elif d2h == 'lrp':
        requests = lrp_requests(tasks, events)
        in_queue_order = requests == sorted(set(requests)) and (not requests or requests[0][0] >= 0)
        # Legacy Sorting may have already reordered D2H. Retain its order
        # unless the additional pass restores the original FIFO contract.
        if not in_queue_order and requests != lrp_requests(tasks, sorted(baseline, key=event_order)):
            return 'd2h-lrp', 'Изменён порядок очереди D2H по готовности версий (LRP)'
    return None


def run_passes(tasks, config, baseline, passes, *, h2d, d2h):
    """Return the chosen schedule and a decision for each pass in request order."""
    result = baseline
    decisions = []
    for name in passes:
        before = result.makespan_us
        candidate_us = None
        reason, detail = 'no-candidate', None
        rejected = []

        def check_strategy(candidate):
            events = sorted(candidate.events, key=event_order)
            failure = h2d_constraint(tasks, events, h2d) or d2h_constraint(tasks, events, d2h, result.events)
            if failure:
                rejected.append(failure)
            return not failure

        try:
            if name == 'improve-prefetch':
                attempts = []

                def observe(kind, stage, variant, *outcome):
                    if kind == 'candidate':
                        attempts.append(outcome[0])
                    elif kind == 'rejected' and outcome == ('capacity',):
                        rejected.append(('capacity', 'Кандидат превышает ёмкость GPU'))

                candidate = improve_prefetch(tasks, config, result, observe=observe,
                                             admissible=check_strategy, on_invalid=rejected.append)
                candidate_us = min(attempts, default=None)
                if candidate is not result:
                    candidate_us = candidate.makespan_us
                    reason = 'improved'
                elif rejected:
                    reason, detail = rejected[0]
                elif attempts:
                    reason = 'below-threshold'
            else:
                candidate = PASSES[name](tasks, config, result)
                if candidate is not result and candidate.events != result.events:
                    candidate_us = candidate.makespan_us
                    if improves(candidate, result, accept_ties=name == 'prefetch-cleanup'):
                        require_valid(tasks, config, candidate)
                        if check_strategy(candidate):
                            reason = 'equal-cleanup' if candidate_us == before else 'improved'
                        else:
                            reason, detail = rejected[0]
                    else:
                        reason = 'no-improvement'
        except (SimulationError, IndexError, KeyError) as exc:
            reason, detail = 'invalid-schedule', str(exc) or 'Поток операций невозможно уложить'

        accepted = reason in ('improved', 'equal-cleanup')
        if accepted:
            changes_residency = name in RESIDENCY_PASSES
            result = replace(candidate, sorting_passes=result.sorting_passes,
                             voluntary_residency_ends=0 if changes_residency else result.voluntary_residency_ends,
                             spill_drops=set() if changes_residency else result.spill_drops)
        after = result.makespan_us
        decisions.append(dict(name=name, before_us=before, candidate_us=candidate_us, after_us=after,
                              delta_us=after-before, accepted=accepted, reason=reason, detail=detail))
    return result, decisions
