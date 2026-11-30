"""Select points for individual residency splits near long Compute waits."""


def split_candidates(tasks, events):
    """Return ordered, unique (job ID, handle) pairs from the current schedule."""
    jobs = {t.job_id: t for t in tasks}
    compute = [e for e in events if e.lane == 'Compute']
    gaps = [(compute[i].start_us - compute[i-1].end_us, i)
            for i in range(1, len(compute))]
    splits = []
    for gap, i in sorted(gaps, reverse=True):
        if gap <= 1e-6 or len(splits) >= 24:
            break
        for event in reversed(compute[max(0, i-3):i]):
            for access in jobs[event.job_id].accesses:
                split = (event.job_id, access.handle)
                if split not in splits and len(splits) < 24:
                    splits.append(split)
    return splits
