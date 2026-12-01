from dataclasses import replace
from unittest import TestCase
from unittest.mock import patch

import dashboard_server
from scripts import benchmark_nntile_graph as bench
from nntile_sim.core.global_planner import schedule
from nntile_sim.model import Access, Task


def corrupt_duration(tasks, cfg, **options):
    result = schedule(tasks, cfg, **options)
    events = [replace(e, end_us=e.end_us - 1) if e.lane == 'Compute' else e
              for e in result.events]
    return replace(result, events=events)


class CheckedRunsTests(TestCase):
    tasks = [Task('1', 'op', None, (Access('A', 4, 'R'),), 0, 0.000010, 0, ())]

    def test_dashboard_rejects_invalid_plan(self):
        payload = dict(trace='tasks_mbs1.rec', policies=['global-planner'],
                       capacity_mib=1, h2d_gbps=1, d2h_gbps=1, chunk_mib=1)
        with patch.object(dashboard_server, 'parse_tasks', return_value=self.tasks), \
             patch.object(dashboard_server, 'global_schedule', side_effect=corrupt_duration):
            row, = dashboard_server.run(payload)['results']
        self.assertEqual(row['status'], 'error')
        self.assertIn('duration mismatch', row['error'])

    def test_benchmark_excludes_invalid_events(self):
        with patch.object(bench, 'global_schedule', side_effect=corrupt_duration):
            rows, events = bench.benchmark(self.tasks, 'test', [1], 1, 1, 1, 'trace')
        row = next(r for r in rows if r['policy'] == 'global-planner')
        self.assertEqual((row['status'], row['validation']), ('error', 'failed'))
        self.assertIn('duration mismatch', row['error'])
        self.assertFalse(any(e['policy'] == 'global-planner' for e in events))
