"""Admit next-task inputs while protecting the current working set."""


def admit_next_inputs(current, following, chunks, capacity_bytes, acquire):
    """Call acquire(key, protected) in access order and return the protected set.

    Charge each admitted input against the budget, including inputs already
    resident. The caller's acquire operation owns eviction and reservation.
    """
    protected = set(current)
    free = capacity_bytes - sum(chunks[key].reserved_bytes for key in current)
    for key, (reads, _) in following.items():
        if reads and key not in protected and chunks[key].reserved_bytes <= free:
            acquire(key, protected)
            protected.add(key)
            free -= chunks[key].reserved_bytes
    return protected
