"""Metrics that compare results for one scheduling instance."""
from math import isfinite


def add_lru_speedups(results):
    """Annotate one batch sharing tasks, capacity, chunking, rates and Compute order."""
    def valid_time(row):
        time = row.get('makespan_us')
        return row['status'] == 'ok' and time is not None and isfinite(time) and time > 0

    reference = next((row['makespan_us'] for row in results
                      if row['policy'] == 'lru-demand' and valid_time(row)), None)
    for row in results:
        row['speedup_vs_lru'] = reference / row['makespan_us'] if reference and valid_time(row) else None
