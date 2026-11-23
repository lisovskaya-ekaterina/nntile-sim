from unittest import TestCase

from test_global_planner import make_tasks
from scripts.benchmark_nntile_graph import benchmark


class TransferBoundExamples(TestCase):
    def test_planner_reaches_optimum_with_contiguous_transfers(self):
        reads = [[(h, "R")] for h in "ABCD"]
        writes = [[(h, "W")] for h in "ABCD"]
        spill = writes + [[("X", "W"), ("Y", "W")]] + reads
        for lane, h2d_speed, optimum, first in [
            ("H2D", 0.4, 10585.76, 0.0),
            ("D2H", 4.0, 11834.336, 100.0),
        ]:
            with self.subTest(lane=lane):
                accesses = reads if lane == "H2D" else spill
                tasks = make_tasks(accesses, dict.fromkeys("ABCDXY", 1048576),
                                   [100] * len(accesses))
                rows, events = benchmark(tasks, lane, [2],
                                         h2d_speed, 0.4, 1, "trace")
                self.assertTrue(all(row["status"] == "ok" for row in rows))
                planner = next(r for r in rows if r["policy"] == "global-planner")
                self.assertEqual(planner["validation"], "passed")
                self.assertAlmostEqual(planner["makespan_us"], optimum)
                self.assertAlmostEqual(planner["lower_bound_us"], optimum)
                intervals = sorted((e["start_us"], e["end_us"]) for e in events
                                   if e["policy"] == "global-planner" and e["lane"] == lane)
                self.assertEqual(len(intervals), 4)
                for start, end in intervals:
                    self.assertAlmostEqual(start, first)
                    self.assertAlmostEqual(end - start, 2621.44)
                    first = end
