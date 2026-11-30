"""Execute a fixed residency plan on the Compute, H2D and D2H lanes."""
from collections import defaultdict, deque
from dataclasses import replace

from ..engine import SimulationError
from .packing import finish_schedule


class PlannedMemory:
    """Maximum planned reservation over admission prefixes.

    A prefetched LOAD adds its reservation from the current prefix until its
    planned position. Charging all loads still ahead of the cursor throughout
    the interval gives a conservative bound without changing planned DROPs.
    """
    def __init__(self, admissions, reserved):
        used = 0
        self.prefix = [used]
        for op, _, _ in admissions:
            used += reserved[op.handle] * (-1 if op.action == 'DROP' else 1)
            self.prefix.append(used)
        self.blocks = [max(self.prefix[i:i+64]) for i in range(0, len(self.prefix), 64)]

    def peak(self, first, last):
        left = (first + 63) // 64
        right = (last + 1) // 64
        if left >= right:
            return max(self.prefix[first:last+1])
        return max(max(self.prefix[first:left*64], default=0),
                   max(self.blocks[left:right]),
                   max(self.prefix[right*64:last+1], default=0))


def execute(tasks, config, operations, accesses, info, *, h2d_strategy, writeback_trigger):
    ready_prefetch = h2d_strategy == "prefetch"
    names = {key: f'{key[0]}:{key[1]}' for key in info}
    chunk_keys = {name: key for key, name in names.items()}
    reserved = {names[key]: chunk.reserved_bytes for key, chunk in info.items()}
    payload = {names[key]: chunk.size_bytes for key, chunk in info.items()}
    required = [{names[key] for key in mode} for mode in accesses]

    # The logical stream marks UNLOAD immediately before the DROP it serves.
    # Associate the request with its producer and the DROP with that request.
    last_write, last_use, writeback = {}, {}, {}
    requests = defaultdict(dict)
    admissions, computes = [], []
    for op in operations:
        if op.lane == 'Compute':
            index = len(computes)
            computes.append((op, len(admissions)))
            for key, (_, writes) in accesses[index].items():
                last_use[names[key]] = index
                if writes:
                    last_write[names[key]] = index
        elif op.lane == 'D2H':
            producer = last_write[op.handle]
            version = (op.handle, producer)
            requests[writeback_trigger(version)][op.handle] = op
            writeback[op.handle] = version
        else:
            drop_version = writeback.pop(op.handle, None) if op.action == 'DROP' else None
            admissions.append((op, last_use.get(op.handle, -1), drop_version))

    pending_by_task = defaultdict(dict)
    previous_admission = {}
    opens_at = defaultdict(list)
    open_tasks = set()
    if ready_prefetch:
        by_id = {task.job_id: i for i, task in enumerate(tasks)}
        for i, task in enumerate(tasks):
            first_ready = 1 + max((by_id[dep] for dep in task.depends_on if dep in by_id), default=-1)
            opens_at[first_ready].append(i)
        open_tasks.update(opens_at[0])
        previous_by_key = {}
        task_index = 0
        for i, (op, _, _) in enumerate(admissions):
            if op.lane == 'H2D':
                while computes[task_index][1] <= i:
                    task_index += 1
                pending_by_task[task_index][i] = None
                previous_admission[i] = previous_by_key.get(op.handle, -1)
            previous_by_key[op.handle] = i
        memory = PlannedMemory(admissions, reserved)

    now = 0.0
    used = 0
    compute_index = admission_index = 0
    h2d = d2h = compute = None
    queue = deque()
    resident = set()
    saved = set()
    events = []
    advanced = set()
    advanced_bytes = 0

    def start(op):
        event = replace(op, start_us=now, end_us=now + (op.end_us - op.start_us))
        events.append(event)
        return event

    def prefetch():
        nonlocal h2d, used, advanced_bytes
        head = compute_index + 1
        free = config.capacity_bytes - used
        if head == len(tasks) or free <= 0 or h2d is not None or compute.end_us <= now:
            return
        head_budget = sum(reserved[key] for key in required[head] - resident)
        for target in sorted(open_tasks):
            if target < head:
                continue
            for index in pending_by_task.get(target, {}):
                if index < admission_index or index in advanced:
                    continue
                op, last_user, _ = admissions[index]
                key = op.handle
                if last_user >= compute_index or previous_admission[index] >= admission_index:
                    continue
                charge = reserved[key]
                if charge > free:
                    continue
                if target != head:
                    if charge > free - head_budget or now + op.end_us > compute.end_us:
                        continue
                if memory.peak(admission_index, index) + advanced_bytes + charge > config.capacity_bytes:
                    continue
                h2d = start(op)
                used += charge
                advanced.add(index)
                advanced_bytes += charge
                del pending_by_task[target][index]
                return

    def start_writeback():
        nonlocal d2h
        if d2h is None and queue:
            version, op = queue[0]
            if compute is None or op.handle not in required[compute_index]:
                queue.popleft()
                d2h = (version, start(op))

    while compute_index < len(tasks) or admission_index < len(admissions) or queue or d2h or h2d:
        start_writeback()

        admission_limit = len(admissions)
        if h2d_strategy != "planned" and compute is not None:
            admission_limit = admission_index
        elif h2d_strategy != "planned" and compute_index < len(tasks):
            admission_limit = computes[compute_index][1]
        while admission_index < admission_limit:
            op, user, version = admissions[admission_index]
            key = op.handle
            if admission_index in advanced:
                advanced.remove(admission_index)
                advanced_bytes -= reserved[key]
                admission_index += 1
                continue
            if op.action == 'DROP':
                # A planned residency can end before any Compute uses it.
                if (user >= compute_index
                        or (h2d is not None and h2d.handle == key)):
                    break
                if version is not None and version not in saved:
                    due = requests.pop(("drop", version), None)
                    if due:
                        queue.append((version, due[key]))
                        start_writeback()
                    break
                resident.remove(key)
                used -= reserved[key]
                saved.discard(version)
                start(op)
            else:
                if used + reserved[key] > config.capacity_bytes:
                    break
                if op.lane == 'H2D' and h2d is not None:
                    break
                used += reserved[key]
                if op.lane == 'H2D':
                    h2d = start(op)
                else:
                    resident.add(key)
                    start(op)
            admission_index += 1

        if compute is None and compute_index < len(computes):
            op, prefix = computes[compute_index]
            keys = required[compute_index]
            if (admission_index >= prefix and keys <= resident
                    and (d2h is None or d2h[0][0] not in keys)):
                compute = start(op)
                if ready_prefetch:
                    open_tasks.discard(compute_index)
                    pending_by_task.pop(compute_index, None)

        if ready_prefetch and compute is not None:
            prefetch()

        completions = [event.end_us for event in (h2d, d2h[1] if d2h else None, compute)
                       if event is not None]
        if not completions:
            if compute_index == len(tasks) and admission_index == len(admissions) and not queue:
                break
            raise SimulationError(f'Planned execution stalled at {now} us')
        now = min(completions)
        if h2d is not None and h2d.end_us == now:
            resident.add(h2d.handle)
            h2d = None
        if d2h is not None and d2h[1].end_us == now:
            saved.add(d2h[0])
            d2h = None
        if compute is not None and compute.end_us == now:
            produced = requests.pop(("compute_end", compute_index), {})
            for key in sorted(produced, key=chunk_keys.__getitem__):
                queue.append(((key, compute_index), produced[key]))
            compute_index += 1
            open_tasks.update(opens_at.get(compute_index, ()))
            compute = None

    return finish_schedule(events, reserved, payload, len(tasks), now)
