"""Smoke tests for the real-trace experiment driver."""
import importlib.util
from pathlib import Path

from nntile_sim.model import Task, Access

SCRIPT = Path(__file__).resolve().parents[1] / 'scripts' / 'benchmark_nntile_graph.py'
spec = importlib.util.spec_from_file_location('benchmark_nntile_graph', SCRIPT)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


def task(jid, accesses, duration_us=10, deps=()):
    return Task(str(jid), str(jid), None,
                tuple(Access(*a) for a in accesses),
                0, duration_us / 1_000_000, None, tuple(str(d) for d in deps))


def test_benchmark_three_policies_per_capacity():
    tasks = [task(1, [('a', 40, 'R')], 40),
             task(2, [('b', 40, 'R')], 10, (1,))]
    rows, event_rows = module.benchmark(
        tasks, 'test.rec', [0.0001], 0.01, 0.01,
        chunk_mib=0.00001, compute_order='topological',
    )
    assert len(rows) == 3
    assert {r['policy'] for r in rows} == set(module.POLICIES)
    assert all(r['status'] == 'ok' for r in rows), rows
    assert all(float(r['speedup_vs_lru']) > 0 for r in rows)
    assert event_rows


def test_benchmark_skips_impossible_capacity():
    tasks = [task(1, [('a', 80, 'R')])]
    rows, event_rows = module.benchmark(
        tasks, 'test.rec', [0.00001], 0.01, 0.01,
        chunk_mib=0.00001, compute_order='topological',
    )
    assert len(rows) == 3
    assert all(r['status'] == 'skipped' for r in rows)
    assert not event_rows


def test_task_footprint_counts_handle_once():
    tasks = [task(1, [('a', 40, 'R'), ('a', 40, 'R')])]
    assert module.minimum_task_footprint(tasks, chunk_bytes=16) == 48


def test_prefetch_comparison_exports_memory_overlap_and_traffic():
    tasks = [task(1, [], 100), task(2, [('b', 40, 'R')])]
    rows, _ = module.benchmark(
        tasks, 'test.rec', [0.0001], 0.01, 0.01, chunk_mib=0.00001,
        compute_order='topological', policies=module.PREFETCH_COMPARISON,
    )
    assert all(row['status'] == 'ok' for row in rows)
    assert {row['policy'] for row in rows} == set(module.PREFETCH_COMPARISON)
    for row in rows:
        assert row['resident_peak_bytes'] <= row['reserved_peak_bytes']
    for row in rows:
        if row['policy'].endswith('-prefetch'):
            assert row['overlap_compute_h2d_us'] == 4
            assert row['prefetch_used_bytes'] == 40
            assert row['h2d_delta_vs_off_bytes'] == 0


def test_sorting_matrix_exports_planner_time_and_transfer_counts():
    tasks = [task(1, [], 100), task(2, [('b', 40, 'R')])]
    policies = tuple(p for p, (_, prefetch, _, _) in module.LRP_POLICIES.items() if prefetch)
    rows, _ = module.benchmark(tasks, 'test.rec', [0.0001], 0.01, 0.01,
                               chunk_mib=0.00001, compute_order='topological', policies=policies)
    assert {(r['victim'], r['sorting']) for r in rows} == {
        ('lru', 'OFF'), ('lru', 'ON'), ('belady', 'OFF'), ('belady', 'ON'),
        ('expected-release', 'OFF'), ('expected-release', 'ON'),
    }
    assert all(r['status'] == 'ok' and r['validation'] == 'passed' for r in rows)
    assert all(r['lrp_h2d'] == 'prefetch' and r['planner_time_s'] > 0 for r in rows)
    assert all(r['h2d_count'] == 4 and r['d2h_count'] == 0 for r in rows)



def test_benchmark_uses_same_chunks_for_all_policies():
    tasks = [task(1, [], 100), task(2, [('a', 24, 'R')])]
    chunk_mib = 10 / module.MIB
    rows, events = module.benchmark(
        tasks, 'test.rec', [30 / module.MIB], 0.01, 0.01, chunk_mib,
        'topological', policies=module.ALL_POLICIES,
    )
    assert len(rows) == 145
    for row in rows:
        assert row['status'] == 'ok' and row['validation'] == 'passed', row
        assert row['chunk_mib'] == chunk_mib
        assert row['h2d_bytes'] == row['resident_peak_bytes'] == 24
        assert row['reserved_peak_bytes'] == 30
        assert {event['handle'] for event in events
                if event['policy'] == row['policy'] and event['lane'] == 'H2D'} == {'a:0', 'a:1', 'a:2'}


def test_benchmark_checks_capacity_in_chunk_slots():
    tasks = [task(1, [('a', 9, 'R'), ('b', 9, 'R')])]
    rows, events = module.benchmark(
        tasks, 'test.rec', [18 / module.MIB], 0.01, 0.01, 10 / module.MIB,
        'topological', policies=module.ALL_POLICIES,
    )
    assert all(row['status'] == 'skipped' for row in rows)
    assert not events
