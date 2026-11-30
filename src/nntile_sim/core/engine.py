"""Conservative, correctness-first three-lane simulator (times in microseconds).

Baseline policy: prepare the next compute task, transfer one missing input at a
 time, evict clean/dirty unpinned objects on demand. H2D, D2H and Compute have
 independent busy intervals. No speculative prefetch yet.
"""
from __future__ import annotations
from dataclasses import dataclass, field
from collections import defaultdict, deque
from heapq import heappush, heappop
from typing import Sequence
from ..model import Task
from ..chunks import Chunk, split_into_chunks
from .scheduling.mrs import EXPECTED_RELEASE, Candidate, ideal_compute_boundaries, select_victim
from .scheduling.residency_end import ResidencyEnd, SpillDrops


VICTIM_POLICIES = ("lru", "belady", EXPECTED_RELEASE)
DEMAND_POLICIES = tuple(f"{victim}-demand" for victim in VICTIM_POLICIES)
REACTIVE_POLICIES = tuple(f"{victim}-{h2d}" for victim in VICTIM_POLICIES for h2d in ("demand", "prefetch"))
MRS_DEMAND = f"{EXPECTED_RELEASE}-demand"

class SimulationError(RuntimeError):
    pass

@dataclass(frozen=True)
class Config:
    capacity_bytes: int
    h2d_bytes_per_us: float
    d2h_bytes_per_us: float
    compute_order: str = 'topological'
    custom_order: tuple[str, ...] | None = None
    memory_policy: str = 'lru-demand'
    chunk_size_bytes: int | None = None
    chunk_allocation: str = "fixed-slot"
    prefetch_depth: int = 0
    chunk_sizes_by_handle: tuple[tuple[str, int], ...] | None = None

    ready_prefetch: bool = False

    def __post_init__(self):
        if self.memory_policy not in (*DEMAND_POLICIES, 'legacy-baseline'):
            raise ValueError('Unknown memory policy')
        if self.memory_policy == MRS_DEMAND:
            if self.chunk_size_bytes is None and self.chunk_sizes_by_handle is None:
                raise ValueError('MRS requires chunking')
            if self.prefetch_depth:
                raise ValueError('MRS supports dependency-ready Prefetch, not prefetch_depth')
        if self.capacity_bytes <= 0 or self.h2d_bytes_per_us <= 0 or self.d2h_bytes_per_us <= 0:
            raise ValueError('Capacity and bandwidths must be positive')
        if self.chunk_size_bytes is not None and self.chunk_size_bytes <= 0:
            raise ValueError('Chunk size must be positive')
        if self.chunk_sizes_by_handle is not None:
            if not isinstance(self.chunk_sizes_by_handle, tuple):
                raise ValueError("chunk_sizes_by_handle must be a tuple of (handle, size) pairs")
            seen = set()
            for pair in self.chunk_sizes_by_handle:
                if not isinstance(pair, tuple) or len(pair) != 2:
                    raise ValueError("Invalid per-handle chunk entry")
                handle, size = pair
                if not isinstance(handle, str) or not handle or handle in seen:
                    raise ValueError("Invalid or duplicate chunk handle")
                if type(size) is not int or size <= 0:
                    raise ValueError("Per-handle chunk sizes must be positive integers")
                seen.add(handle)
        if self.chunk_allocation not in ("fixed-slot", "exact-size"):
            raise ValueError("Unknown chunk allocation mode")
        if self.ready_prefetch and (self.prefetch_depth or self.memory_policy == 'legacy-baseline'):
            raise ValueError('Dependency-ready prefetch requires a reactive policy and prefetch_depth=0')
        if type(self.prefetch_depth) is not int or self.prefetch_depth < 0:
            raise ValueError("Prefetch depth must be a non-negative integer")

        if self.chunk_allocation == "exact-size" and self.chunk_size_bytes is None and self.chunk_sizes_by_handle is None:
            raise ValueError("Exact-size allocation requires chunking")
        if (
            self.memory_policy == "legacy-baseline"
            and (self.chunk_size_bytes is not None or self.chunk_sizes_by_handle is not None)
        ):
            raise ValueError(
                "Chunking is not supported for legacy-baseline"
            )

@dataclass(frozen=True)
class Event:
    lane: str
    action: str
    handle: str | None
    job_id: str | None
    start_us: float
    end_us: float
    used_bytes_after: int

@dataclass
class SimulationResult:
    events: list[Event]
    makespan_us: float
    peak_bytes: int
    h2d_bytes: int
    d2h_bytes: int
    completed_jobs: int
    prefetch_stats: dict[str, int] = field(default_factory=dict)
    sorting_passes: tuple[str, ...] = ()
    voluntary_residency_ends: int = 0
    spill_drops: set[tuple[str, int]] = field(default_factory=set)
    pass_log: list[dict] = field(default_factory=list)


def order_tasks(tasks: Sequence[Task], mode: str = 'topological', custom: Sequence[str] | None = None) -> list[Task]:
    by_id = {t.job_id: t for t in tasks}
    if len(by_id) != len(tasks):
        raise SimulationError('Duplicate JobId')
    if mode == 'trace':
        result = sorted(tasks, key=lambda t: (t.start_time, t.job_id))
    elif mode == 'custom':
        if custom is None or len(custom) != len(tasks) or set(custom) != set(by_id) or len(set(custom)) != len(custom):
            raise SimulationError('Custom order must contain each JobId exactly once')
        result = [by_id[j] for j in custom]
    elif mode == 'submit-time':
        dated = [t for t in tasks if t.submit_time is not None]
        for t in dated:
            if not t.submit_time.is_finite():
                raise SimulationError(f'JobId {t.job_id}: invalid SubmitTime {t.submit_time}')
        missing = []
        if len(dated) != len(tasks):
            missing = [t for t in order_tasks(tasks) if t.submit_time is None]
        result = missing + sorted(dated, key=lambda t: (
            t.submit_time, t.submit_order is None,
            t.submit_order if t.submit_order is not None else 0, t.job_id,
        ))
    elif mode == 'topological':
        # Stable lexicographical topological ordering using networkx.
        import networkx as nx
        graph = nx.DiGraph()
        graph.add_nodes_from(by_id)
        graph.add_edges_from((dep, t.job_id) for t in tasks
                             for dep in set(t.depends_on) if dep in by_id)
        try:
            ids = nx.lexicographical_topological_sort(
                graph, key=lambda jid: (by_id[jid].start_time, jid))
            result = [by_id[jid] for jid in ids]
        except nx.NetworkXUnfeasible as exc:
            raise SimulationError('Dependency cycle detected') from exc
    else:
        raise ValueError(f'Unknown compute order: {mode}')
    seen = set()
    for t in result:
        for dep in t.depends_on:
            if dep not in by_id or dep in seen:
                continue
            if mode == 'submit-time':
                precursor = by_id[dep]
                raise SimulationError(
                    f'Submit Time order violates dependency: JobId {dep} '
                    f'(SubmitTime={precursor.submit_time}) must precede JobId {t.job_id} '
                    f'(SubmitTime={t.submit_time})'
                )
            raise SimulationError(f'Order violates dependency of {t.job_id}')
        seen.add(t.job_id)
    return result

class Simulator:
    def __init__(self, tasks: Sequence[Task], config: Config, *, residency_end=ResidencyEnd()):
        self.tasks = order_tasks(tasks, config.compute_order, config.custom_order)
        self.config = config
        self.residency_end = residency_end
        if residency_end.release_dead and (
                config.chunk_size_bytes is None and config.chunk_sizes_by_handle is None
                or config.memory_policy == 'legacy-baseline' or config.prefetch_depth):
            raise ValueError('Release Dead requires a chunked reactive strategy')

    def _run_chunked_demand(self, policy: str) -> SimulationResult:
        """Sequential demand-only simulation with independent GPU chunks."""
        tasks, cfg = self.tasks, self.config

        sizes = {}
        for task in tasks:
            for a in task.accesses:
                if a.size_bytes <= 0:
                    raise SimulationError(f"Invalid size for {a.handle}")
                if a.handle in sizes and sizes[a.handle] != a.size_bytes:
                    raise SimulationError(f"Inconsistent size for {a.handle}")
                sizes[a.handle] = a.size_bytes

        chunks_by_handle = self._build_chunks(sizes)
        chunks = {
            chunk.key: chunk
            for handle_chunks in chunks_by_handle.values()
            for chunk in handle_chunks
        }

        def allocation_bytes(key):
            chunk = chunks[key]
            if cfg.chunk_allocation == "exact-size":
                return chunk.size_bytes
            return chunk.reserved_bytes

        # Future uses and remaining accesses are tracked per chunk.
        future_uses = defaultdict(deque)
        remaining = defaultdict(int)

        for task_idx, task in enumerate(tasks):
            for handle in {a.handle for a in task.accesses}:
                for chunk in chunks_by_handle[handle]:
                    remaining[chunk.key] += 1
                    future_uses[chunk.key].append(task_idx)

        if policy == MRS_DEMAND:
            ideal = ideal_compute_boundaries(tasks)
        if policy == MRS_DEMAND or self.residency_end.release_dead:
            reads = [{access.handle for access in {a.handle: a for a in task.accesses}.values()
                      if access.reads_previous_value} for task in tasks]

        def needs_writeback(key):
            return key in dirty and remaining[key] > 0

        def mrs_candidate(key):
            nxt = future_uses[key][0] if future_uses[key] else None
            return Candidate(key, allocation_bytes(key), chunks[key].size_bytes,
                             ideal[last_touch.get(key, 0)], needs_writeback(key),
                             nxt if nxt is not None else float("inf"),
                             ideal[nxt] if nxt is not None else float("inf"),
                             nxt is not None and key[0] in reads[nxt])

        # A handle's first access determines its initial CPU availability.
        first = {}
        for task in tasks:
            for a in task.accesses:
                first.setdefault(a.handle, a.reads_previous_value)

        cpu = {
            chunk.key
            for handle, handle_chunks in chunks_by_handle.items()
            if first[handle]
            for chunk in handle_chunks
        }

        gpu = set()
        dirty = set()
        last_touch = {}

        clock = 0
        now = 0.0
        used = peak = h2d_bytes = d2h_bytes = 0
        events = []

        def emit(lane, action, handle, job, duration):
            nonlocal now
            start = now
            now += duration
            events.append(
                Event(lane, action, handle, job, start, now, used)
            )

        def chunk_name(key):
            return f"{key[0]}:{key[1]}"

        spill_drops = SpillDrops() if self.residency_end.spill_idle else None

        def end_residency(key, reason=None):
            nonlocal now, used, d2h_bytes
            writeback = needs_writeback(key)
            if writeback:
                start = now
                size = chunks[key].size_bytes
                d2h_bytes += size
                now += size / cfg.d2h_bytes_per_us
                cpu.add(key)
            gpu.remove(key)
            dirty.discard(key)
            used -= allocation_bytes(key)
            if writeback:
                events.append(Event("D2H", "UNLOAD", chunk_name(key), None, start, now, used))
            events.append(Event("Memory", "DROP", chunk_name(key), None, now, now, used))
            if spill_drops is not None:
                spill_drops.record(chunk_name(key), reason)

        voluntary_ends = 0
        for task_idx, task in enumerate(tasks):
            accesses = {a.handle: a for a in task.accesses}

            required = {
                chunk.key
                for handle in accesses
                for chunk in chunks_by_handle[handle]
            }

            required_size = sum(
                allocation_bytes(key) for key in required
            )

            if required_size > cfg.capacity_bytes:
                raise SimulationError(
                    f"Task {task.job_id} requires more GPU memory than capacity"
                )

            for key in required:
                assert future_uses[key][0] == task_idx
                future_uses[key].popleft()

            # Stable order of chunk preparation.
            for key in sorted(required):
                if key in gpu:
                    continue

                chunk = chunks[key]

                while used + allocation_bytes(key) > cfg.capacity_bytes:
                    candidates = gpu - required

                    if not candidates:
                        raise SimulationError(
                            f"No evictable data before task {task.job_id}"
                        )

                    if policy == MRS_DEMAND:
                        victim = select_victim(map(mrs_candidate, candidates),
                                               used + allocation_bytes(key) - cfg.capacity_bytes,
                                               ideal[task_idx], cfg.h2d_bytes_per_us, cfg.d2h_bytes_per_us)
                    elif policy == "belady-demand":
                        victim = max(
                            candidates,
                            key=lambda k: (
                                future_uses[k][0]
                                if future_uses[k]
                                else float("inf"),
                                -chunks[k].size_bytes,
                                k,
                            ),
                        )
                    else:
                        victim = min(
                            candidates,
                            key=lambda k: (
                                last_touch.get(k, -1),
                                chunks[k].size_bytes,
                                k,
                            ),
                        )

                    end_residency(victim)

                used += allocation_bytes(key)
                peak = max(peak, used)
                gpu.add(key)

                access = accesses[key[0]]

                if access.reads_previous_value:
                    if key not in cpu:
                        raise SimulationError(
                            f"No valid version of {chunk_name(key)} "
                            f"before task {task.job_id}"
                        )

                    h2d_bytes += chunk.size_bytes

                    emit(
                        "H2D",
                        "LOAD",
                        chunk_name(key),
                        None,
                        chunk.size_bytes / cfg.h2d_bytes_per_us,
                    )
                else:
                    events.append(
                        Event(
                            "Memory",
                            "ALLOC",
                            chunk_name(key),
                            None,
                            now,
                            now,
                            used,
                        )
                    )

            emit(
                "Compute",
                task.name,
                None,
                task.job_id,
                task.duration_us,
            )

            pressure = False
            if self.residency_end.require_next_pressure and task_idx + 1 < len(tasks):
                following = {a.handle for a in tasks[task_idx + 1].accesses}
                pressure = used + sum(allocation_bytes(chunk.key) for handle in following
                                      for chunk in chunks_by_handle[handle] if chunk.key not in gpu) > cfg.capacity_bytes
            finished = ([chunk.key for handle in accesses for chunk in chunks_by_handle[handle]]
                        if self.residency_end.spill_idle else sorted(required))
            if self.residency_end.smallest_first:
                finished.sort(key=lambda key: chunks[key].size_bytes)
            clock += 1
            for key in finished:
                last_touch[key] = clock
                remaining[key] -= 1

                if accesses[key[0]].writes_value:
                    dirty.add(key)
                    cpu.discard(key)
                if self.residency_end.release_dead:
                    nxt = future_uses[key][0] if future_uses[key] else float("inf")
                    reason = self.residency_end.reason(
                        job_id=task.job_id, handle=key[0], task_index=task_idx, next_index=nxt,
                        next_reads=nxt != float("inf") and key[0] in reads[nxt], next_pressure=pressure)
                    if reason is not None:
                        end_residency(key, reason)
                        voluntary_ends += 1

        return SimulationResult(
            events,
            now,
            peak,
            h2d_bytes,
            d2h_bytes,
            len(tasks),
            voluntary_residency_ends=voluntary_ends,
            spill_drops=spill_drops.marked if spill_drops is not None else set(),
        )

    def _run_prefetch(self) -> SimulationResult:
        """One-task lookahead with asynchronous transfers and safe eviction."""
        tasks, cfg = self.tasks, self.config

        if cfg.chunk_size_bytes is not None or cfg.chunk_sizes_by_handle is not None:
            raise SimulationError(
                "Chunked prefetch is not implemented yet"
            )

        sizes = {}
        first_read = {}

        for task in tasks:
            for access in task.accesses:
                handle = access.handle
                if access.size_bytes <= 0:
                    raise SimulationError("Invalid handle size")
                if handle in sizes and sizes[handle] != access.size_bytes:
                    raise SimulationError("Inconsistent handle size")
                sizes[handle] = access.size_bytes
                first_read.setdefault(handle, access.reads_previous_value)

        cpu = {h for h, reads in first_read.items() if reads}
        gpu = set()
        reserved = set()
        dirty = set()
        last_touch = {}
        future_uses = self._build_future_uses()

        used = peak = h2d_bytes = 0
        now = 0.0
        events = []

        # End time and handle of the active H2D transfer.
        h2d = None
        # Active D2H transfer: (end_time, handle, start_time).
        d2h = None
        d2h_bytes = 0

        def required(task):
            return {a.handle for a in task.accesses}

        for task in tasks:
            required_bytes = sum(
                sizes[h] for h in required(task)
            )

            if required_bytes > cfg.capacity_bytes:
                raise SimulationError(
                    f"Task {task.job_id} requires "
                    f"{required_bytes} bytes, "
                    f"exceeds GPU capacity "
                    f"{cfg.capacity_bytes} bytes"
                )

        def consume_future_uses(task_idx):
            for h in required(tasks[task_idx]):
                assert future_uses[h]
                assert future_uses[h][0] == task_idx
                future_uses[h].popleft()

        def needs_writeback(handle):
            return handle in dirty and bool(future_uses[handle])

        def evict_one(protected, speculative=False):
            nonlocal used, d2h, d2h_bytes

            if d2h is not None:
                return False

            candidates = [
                h for h in gpu - protected
                if h not in reserved
            ]

            if not candidates:
                return False

            if cfg.memory_policy == "belady-demand":
                victim = max(
                    candidates,
                    key=lambda h: (
                        future_uses[h][0]
                        if future_uses[h]
                        else float("inf"),
                        h,
                    ),
                )
            else:
                victim = min(
                    candidates,
                    key=lambda h: (
                        last_touch.get(h, -1),
                        h,
                    ),
                )

            if speculative and not needs_writeback(victim):
                # Keep clean evictions demand-driven; do not change
                # LRU/Belady decisions merely for lookahead.
                return False

            if needs_writeback(victim):
                duration = sizes[victim] / cfg.d2h_bytes_per_us
                d2h = (now + duration, victim, now)
                d2h_bytes += sizes[victim]
                return False

            # Clean or dead dirty data can be dropped immediately.
            gpu.remove(victim)
            dirty.discard(victim)
            used -= sizes[victim]

            events.append(
                Event("Memory", "DROP", victim, None, now, now, used)
            )

            return True

        def ensure_space(handle, task, speculative):
            nonlocal used

            if sizes[handle] > cfg.capacity_bytes:
                raise SimulationError(
                    f"Handle {handle} exceeds GPU capacity"
                )

            protected = required(task)

            if running is not None:
                protected |= required(running)

            while used + sizes[handle] > cfg.capacity_bytes:
                if d2h is not None:
                    # The victim still occupies GPU memory until D2H completes.
                    return False

                if not evict_one(protected, speculative=speculative):
                    if d2h is not None or speculative:
                        # A speculative eviction may start D2H, but must not
                        # stall the currently running Compute task.
                        return False

                    raise SimulationError(
                        f"No evictable data before task {task.job_id}"
                    )

            return True

        def prepare(task, speculative=False):
            nonlocal used, peak, h2d_bytes, h2d

            for access in task.accesses:
                h = access.handle

                if h in gpu or h in reserved:
                    continue

                if h not in cpu:
                    # Output-only allocation is permitted.
                    if access.reads_previous_value:
                        raise SimulationError(
                            f"No valid version of {h}"
                        )

                    if not ensure_space(h, task, speculative):
                        return

                    used += sizes[h]
                    peak = max(peak, used)
                    gpu.add(h)
                    continue

                if h2d is not None:
                    return

                if not ensure_space(h, task, speculative):
                    return

                used += sizes[h]
                peak = max(peak, used)
                reserved.add(h)
                h2d_bytes += sizes[h]

                duration = sizes[h] / cfg.h2d_bytes_per_us
                h2d = (now + duration, h, now)
                return

        next_idx = 0
        running = None
        compute_end = None
        completed = 0

        while (
            next_idx < len(tasks)
            or running is not None
            or h2d is not None
            or d2h is not None
        ):
            if running is None and next_idx < len(tasks):
                prepare(tasks[next_idx])

                unloading = {d2h[1]} if d2h is not None else set()
                if required(tasks[next_idx]) <= gpu - unloading:
                    consume_future_uses(next_idx)

                    running = tasks[next_idx]
                    compute_end = now + running.duration_us
                    events.append(
                        Event(
                            "Compute",
                            running.name,
                            None,
                            running.job_id,
                            now,
                            compute_end,
                            used,
                        )
                    )
                    next_idx += 1

            # Prepare the immediate successor while Compute runs. If it
            # cannot fit, evict only data unused by both tasks; a live dirty
            # victim starts asynchronous D2H without blocking Compute.
            if running is not None and next_idx < len(tasks):
                prepare(tasks[next_idx], speculative=True)

            times = [
                t for t in (
                    compute_end if running is not None else None,
                    h2d[0] if h2d is not None else None,
                    d2h[0] if d2h is not None else None,
                )
                if t is not None
            ]

            if not times:
                if next_idx < len(tasks):
                    raise SimulationError("Prefetch scheduler stalled")
                break

            now = min(times)

            if d2h is not None and d2h[0] == now:
                _, h, start = d2h

                cpu.add(h)
                gpu.remove(h)
                dirty.discard(h)
                used -= sizes[h]

                events.append(
                    Event("D2H", "UNLOAD", h, None, start, now, used)
                )
                events.append(
                    Event("Memory", "DROP", h, None, now, now, used)
                )

                d2h = None

            if h2d is not None and h2d[0] == now:
                _, h, start = h2d
                reserved.remove(h)
                gpu.add(h)
                events.append(
                    Event("H2D", "LOAD", h, None, start, now, used)
                )
                h2d = None

            if running is not None and compute_end == now:
                completed += 1

                for access in running.accesses:
                    last_touch[access.handle] = completed

                    if access.writes_value:
                        dirty.add(access.handle)
                        cpu.discard(access.handle)

                running = None
                compute_end = None

        return SimulationResult(
            events=events,
            makespan_us=now,
            peak_bytes=peak,
            h2d_bytes=h2d_bytes,
            d2h_bytes=d2h_bytes,
            completed_jobs=completed,
        )

    def run(self) -> SimulationResult:
        if self.config.ready_prefetch:
            from .ready_prefetch import schedule_ready_prefetch

            chunks = None
            if self.config.chunk_size_bytes is not None or self.config.chunk_sizes_by_handle is not None:
                sizes = {a.handle: a.size_bytes for task in self.tasks for a in task.accesses}
                chunks = self._build_chunks(sizes)
            return schedule_ready_prefetch(self.tasks, self.config, chunks, residency_end=self.residency_end)

        if self.config.prefetch_depth > 0:
            if self.config.prefetch_depth != 1:
                raise SimulationError(
                    "Only prefetch_depth=1 is supported currently"
                )
            if self.config.memory_policy == "legacy-baseline":
                raise SimulationError(
                    "Prefetch depth is not configurable for legacy-baseline"
                )
            return self._run_prefetch()

        if self.config.memory_policy in DEMAND_POLICIES:
            if self.config.chunk_size_bytes is not None or self.config.chunk_sizes_by_handle is not None:
                return self._run_chunked_demand(self.config.memory_policy)
            return self._run_demand(self.config.memory_policy)

        if self.config.memory_policy == 'legacy-baseline':
            return self._run_legacy()

        raise SimulationError('Unknown memory policy')

    def _build_future_uses(self):
        """Map each handle to ordered indices of tasks using it."""
        future_uses = defaultdict(deque)

        for task_idx, task in enumerate(self.tasks):
            for handle in {a.handle for a in task.accesses}:
                future_uses[handle].append(task_idx)

        return future_uses

    def _build_chunks(
        self,
        sizes: dict[str, int],
    ) -> dict[str, tuple[Chunk, ...]]:
        """Build placement units for all handles."""
        chunk_size = self.config.chunk_size_bytes
        overrides = dict(self.config.chunk_sizes_by_handle or ())
        unknown = set(overrides) - set(sizes)
        if unknown:
            raise SimulationError(f"Chunk plan references unknown handles: {sorted(unknown)!r}")

        return {
            handle: split_into_chunks(
                handle,
                size,
                overrides.get(handle, chunk_size if chunk_size is not None else size),
            )
            for handle, size in sizes.items()
        }

    def _run_demand(self, policy: str) -> SimulationResult:
        """Sequential demand-only execution with LRU eviction; no future-task transfers.

        A write-only access can allocate/overwrite without fetching an old version.
        Clean copies can be dropped, dirty live copies require writeback.
        """
        tasks, cfg = self.tasks, self.config
        future_uses = self._build_future_uses() if policy == 'belady-demand' else None
        sizes = {}
        remaining = defaultdict(int)
        for task in tasks:
            for a in task.accesses:
                if a.size_bytes <= 0:
                    raise SimulationError(f'Invalid size for {a.handle}')
                if a.handle in sizes and sizes[a.handle] != a.size_bytes:
                    raise SimulationError(f'Inconsistent size for {a.handle}')
                sizes[a.handle] = a.size_bytes
                remaining[a.handle] += 1
        # Inputs whose first use reads are initially CPU-resident.
        first = {}
        for task in tasks:
            for a in task.accesses:
                first.setdefault(a.handle, a.reads_previous_value)
        cpu = {h for h, reads in first.items() if reads}
        gpu, dirty = set(), set()
        last_touch = {}  # logical LRU recency, updated on Compute access
        clock = 0
        now = 0.0
        used = peak = h2d_bytes = d2h_bytes = 0
        events = []

        def emit(lane, action, handle, job, duration):
            nonlocal now
            start = now
            now += duration
            events.append(Event(lane, action, handle, job, start, now, used))

        for task_idx, task in enumerate(tasks):
            accesses = {a.handle: a for a in task.accesses}

            if future_uses is not None:
                for h in accesses:
                    assert future_uses[h][0] == task_idx
                    future_uses[h].popleft()
            required = set(accesses)
            required_size = sum(sizes[h] for h in required)
            if required_size > cfg.capacity_bytes:
                raise SimulationError(f'Task {task.job_id} requires more GPU memory than capacity')
            # All handles of this task are protected during preparation.
            for h, a in accesses.items():
                if h in gpu:
                    continue
                size = sizes[h]
                while used + size > cfg.capacity_bytes:
                    candidates = gpu - required
                    if not candidates:
                        raise SimulationError(f'No evictable data before task {task.job_id}')
                    if policy == 'belady-demand':
                        victim = max(
                            candidates,
                            key=lambda h: (
                                future_uses[h][0] if future_uses[h] else float('inf'),
                                h,
                            ),
                        )
                    else:
                        victim = min(
                            candidates,
                            key=lambda h: (last_touch.get(h, -1), h),
                        )
                    if victim in dirty and remaining[victim] > 0:
                        d2h_bytes += sizes[victim]
                        # D2H completion releases GPU allocation.
                        # Transfer completes before the allocation is released.
                        start = now
                        now += sizes[victim] / cfg.d2h_bytes_per_us
                        cpu.add(victim)
                        gpu.remove(victim)
                        dirty.discard(victim)
                        used -= sizes[victim]
                        events.append(Event('D2H', 'UNLOAD', victim, None, start, now, used))
                    else:
                        gpu.remove(victim)
                        dirty.discard(victim)
                        used -= sizes[victim]
                    if victim not in cpu or remaining[victim] == 0:
                        # A dead dirty value may be dropped without writeback.
                        pass
                    events.append(Event('Memory', 'DROP', victim, None, now, now, used))
                used += size
                peak = max(peak, used)
                gpu.add(h)
                if a.reads_previous_value:
                    if h not in cpu:
                        raise SimulationError(f'No valid version of {h} before task {task.job_id}')
                    h2d_bytes += size
                    emit('H2D', 'LOAD', h, None, size / cfg.h2d_bytes_per_us)
                else:
                    # W-only allocation; no H2D.
                    events.append(Event('Memory', 'ALLOC', h, None, now, now, used))
            emit('Compute', task.name, None, task.job_id, task.duration_us)
            for h, a in accesses.items():
                clock += 1
                last_touch[h] = clock
                remaining[h] -= 1
                if a.writes_value:
                    dirty.add(h)
                    cpu.discard(h)
        return SimulationResult(events, now, peak, h2d_bytes, d2h_bytes, len(tasks))

    def _run_legacy(self) -> SimulationResult:
        tasks, cfg = self.tasks, self.config
        sizes = {}
        first_read = {}
        remaining = defaultdict(int)
        for task in tasks:
            for a in task.accesses:
                if a.size_bytes <= 0:
                    raise SimulationError(f'Invalid size for {a.handle}')
                if a.handle in sizes and sizes[a.handle] != a.size_bytes:
                    raise SimulationError(f'Inconsistent size for {a.handle}')
                sizes[a.handle] = a.size_bytes
                first_read.setdefault(a.handle, a.reads_previous_value)
                remaining[a.handle] += 1
        cpu = {h for h, reads in first_read.items() if reads}
        gpu, dirty, reserved, unloading = set(), set(), set(), set()
        used = peak = h2d_bytes = d2h_bytes = 0
        now = 0.0
        seq = 0
        pending = []
        busy = set()
        events = []
        running = None
        next_idx = finished = 0
        pinned = set()

        def schedule(lane, action, h, job, duration):
            nonlocal seq
            if lane in busy:
                raise SimulationError(f'{lane} double booked')
            if duration < 0:
                raise SimulationError('Negative duration')
            busy.add(lane)
            seq += 1
            heappush(pending, (now + duration, seq, lane, action, h, job, now))

        def prepare(task):
            nonlocal used, peak, h2d_bytes, d2h_bytes
            required = {a.handle for a in task.accesses}
            if sum(sizes[h] for h in required) > cfg.capacity_bytes:
                raise SimulationError(f'Task {task.job_id} requires more GPU memory than capacity')
            # Reserve all data for the current compute and its immediate successor.
            protected = required | pinned | reserved | unloading
            progress = False
            for a in task.accesses:
                h = a.handle
                if h in gpu or h in reserved or h in unloading:
                    continue
                size = sizes[h]
                if used + size > cfg.capacity_bytes:
                    continue
                if h in cpu:
                    if 'H2D' in busy:
                        continue
                    used += size
                    peak = max(peak, used)
                    reserved.add(h)
                    h2d_bytes += size
                    schedule('H2D', 'LOAD', h, None, size / cfg.h2d_bytes_per_us)
                    progress = True
                elif first_read[h] and h not in gpu:
                    raise SimulationError(f'No valid version of {h}')
                else:
                    # An output-only handle can be allocated without H2D.
                    used += size
                    peak = max(peak, used)
                    gpu.add(h)
                    progress = True
            missing = any(h not in gpu and h not in reserved for h in required)
            if missing and 'D2H' not in busy:
                candidates = sorted((h for h in gpu if h not in protected),
                                    key=lambda h: (h in dirty, -sizes[h], h))
                if candidates:
                    h = candidates[0]
                    if h in dirty and remaining[h] > 0:
                        unloading.add(h)
                        d2h_bytes += sizes[h]
                        schedule('D2H', 'UNLOAD', h, None, sizes[h] / cfg.d2h_bytes_per_us)
                    else:
                        gpu.remove(h)
                        dirty.discard(h)
                        used -= sizes[h]
                        events.append(Event('Memory', 'DROP', h, None, now, now, used))
                    progress = True
            return progress

        while finished < len(tasks) or pending:
            # Dispatch at the current timestamp before advancing virtual time.
            while True:
                progressed = False
                if next_idx < len(tasks):
                    task = tasks[next_idx]
                    progressed |= prepare(task)
                    required = {a.handle for a in task.accesses}
                    if running is None and not (required & (reserved | unloading)) and required <= gpu:
                        pinned = required
                        running = task
                        schedule('Compute', task.name, None, task.job_id, task.duration_us)
                        next_idx += 1
                        progressed = True
                if not progressed:
                    break
            if not pending:
                if finished < len(tasks):
                    raise SimulationError(f'Deadlock before task {tasks[next_idx].job_id if next_idx < len(tasks) else "end"}: '
                                          f'used={used}, capacity={cfg.capacity_bytes}')
                break
            end = pending[0][0]
            now = end
            # Process all completions at the same timestamp before redispatching.
            while pending and pending[0][0] == end:
                _, _, lane, action, h, job, start = heappop(pending)
                busy.remove(lane)
                if lane == 'H2D':
                    reserved.remove(h)
                    gpu.add(h)
                elif lane == 'D2H':
                    unloading.remove(h)
                    dirty.remove(h)
                    cpu.add(h)
                    gpu.remove(h)
                    used -= sizes[h]
                elif lane == 'Compute':
                    assert running is not None and running.job_id == job
                    for a in running.accesses:
                        remaining[a.handle] -= 1
                        if a.writes_value:
                            dirty.add(a.handle)
                            cpu.discard(a.handle)
                    running = None
                    pinned = set()
                    finished += 1
                events.append(Event(lane, action, h, job, start, end, used))
        return SimulationResult(events, now, peak, h2d_bytes, d2h_bytes, finished)
