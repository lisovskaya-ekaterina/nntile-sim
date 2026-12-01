"""Floating-point comparison policy for simulated timestamps in microseconds."""
from math import ulp

TIME_TOLERANCE_US = 1e-6


def time_tolerance_us(a_us, b_us, minimum_us=TIME_TOLERANCE_US):
    """Keep the historical absolute floor, with four ULPs at timestamp scale."""
    return max(minimum_us, 4 * max(ulp(a_us), ulp(b_us)))


def time_precedes(a_us, b_us):
    """Whether a is meaningfully earlier than b for a boundary comparison."""
    gap = b_us - a_us
    return gap > TIME_TOLERANCE_US and gap > time_tolerance_us(a_us, b_us)
