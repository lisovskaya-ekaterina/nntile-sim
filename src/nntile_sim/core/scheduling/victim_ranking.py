"""Historical deadline-based eviction rankings on the ideal Compute timeline."""


def historical_rank(key, last_end_us, payload_bytes, needs_writeback, next_index,
                    deadline_us, d2h_bytes_per_us, *, prefer_clean=False):
    """Return the maximization key for an eligible eviction candidate."""
    ready = last_end_us + (payload_bytes / d2h_bytes_per_us if needs_writeback else 0)
    if prefer_clean:
        return ready <= deadline_us, not needs_writeback, next_index, key
    return ready <= deadline_us, next_index, not needs_writeback, key
