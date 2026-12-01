"""Generate parameter combinations and evaluate schedules independently."""
from itertools import product

from .bounds import BOUND_TOLERANCE_US, bound_status


def strategy_combinations(**axes):
    """Yield options in the order of the supplied axes and their values."""
    for values in product(*axes.values()):
        yield dict(zip(axes, values))


def improves(candidate, incumbent, *, minimum_gain_us=0.0, accept_ties=False):
    """Compare makespans using the threshold and tie policy of the caller."""
    limit = incumbent.makespan_us - minimum_gain_us
    if accept_ties:
        return candidate.makespan_us <= limit
    return candidate.makespan_us < limit


class ScheduleSearch:
    """Track an incumbent as an ordered stream of schedules is considered."""

    def __init__(self, initial, *, observe=None):
        self.best = initial
        self.observe = observe

    def report(self, *event):
        if self.observe is not None:
            self.observe(*event)

    def consider(self, stage, variant, candidate, *, minimum_gain_us=0.0,
                 accept_ties=False, admissible=None):
        """Accept an improving candidate if it also passes the optional check."""
        accepted = improves(candidate, self.best, minimum_gain_us=minimum_gain_us,
                            accept_ties=accept_ties)
        if accepted and admissible is not None:
            accepted = admissible(candidate)
        self.report('candidate', stage, variant, candidate.makespan_us, accepted)
        if accepted:
            self.best = candidate
        return accepted

    def reached_bound(self, stage, bound_us, *, tolerance_us=BOUND_TOLERANCE_US):
        """Check the bound only when the caller asks to stop or skip a stage."""
        makespan = self.best.makespan_us
        reached = bound_status(makespan, bound_us, tolerance_us=tolerance_us) == 'reached'
        self.report('bound', stage, makespan, bound_us, reached)
        return reached
