"""Rank eviction candidates on the ideal Compute timeline."""
from math import inf
from typing import NamedTuple


EXPECTED_RELEASE = "expected-release"


def ideal_compute_boundaries(tasks):
    boundaries = [0.0]
    for task in tasks:
        boundaries.append(boundaries[-1] + task.duration_us)
    return boundaries


class Candidate(NamedTuple):
    key: tuple[str, int]
    reserved_bytes: int
    payload_bytes: int
    last_end_us: float
    needs_writeback: bool
    next_index: int | float
    next_start_us: float
    needs_reload: bool


def score(candidate, deficit_bytes, deadline_us, h2d_bytes_per_us, d2h_bytes_per_us):
    release = candidate.last_end_us + (
        candidate.payload_bytes / d2h_bytes_per_us if candidate.needs_writeback else 0
    )
    if candidate.next_index == inf:
        slack = inf
    else:
        reload_us = candidate.payload_bytes / h2d_bytes_per_us if candidate.needs_reload else 0.0
        slack = candidate.next_start_us - deadline_us - reload_us
    return (candidate.reserved_bytes >= deficit_bytes, -release, slack,
            candidate.next_index, candidate.key)


def select_victim(candidates, deficit_bytes, deadline_us, h2d_bytes_per_us, d2h_bytes_per_us):
    """Return the key with maximum MRS, or None when no candidate is eligible."""
    best = max(candidates, key=lambda candidate: score(
        candidate, deficit_bytes, deadline_us, h2d_bytes_per_us, d2h_bytes_per_us
    ), default=None)
    return best.key if best is not None else None
