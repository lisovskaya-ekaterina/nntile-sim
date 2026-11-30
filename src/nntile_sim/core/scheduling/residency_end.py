"""Rules for ending a chunk's residency after a Compute operation."""
from collections import Counter
from dataclasses import dataclass
from math import inf


@dataclass(frozen=True)
class ResidencyEnd:
    release_dead: bool = False
    spill_idle: bool = False
    split_after: tuple[str, str] | None = None
    require_next_pressure: bool = False
    smallest_first: bool = False

    def should_end(self, **state):
        return self.reason(**state) is not None

    def reason(self, *, job_id, handle, task_index, next_index, next_reads, next_pressure):
        """Decide whether to end this residency using the updated access state."""
        if not self.release_dead:
            return None
        if next_index == inf or not next_reads:
            return 'dead'
        if (self.spill_idle and next_index > task_index + 1
                and (not self.require_next_pressure or next_pressure)):
            return 'spill'
        if self.split_after == (job_id, handle):
            return 'split'
        return None


class SpillDrops:
    """Record spill DROP ordinals per chunk, independently of event timing."""
    def __init__(self):
        self.counts = Counter()
        self.marked = set()

    def record(self, handle, reason):
        self.counts[handle] += 1
        if reason == 'spill':
            self.marked.add((handle, self.counts[handle]))
