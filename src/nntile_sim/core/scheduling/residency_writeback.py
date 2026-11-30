"""Determine whether an ending residency must preserve its version."""


def needs_writeback(dirty, has_next_use, next_reads, *, skip_overwritten=False):
    """Preserve a dirty live value unless its next use replaces it entirely."""
    return dirty and has_next_use and (not skip_overwritten or next_reads)
