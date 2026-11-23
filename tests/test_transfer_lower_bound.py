from random import Random
from unittest import TestCase

from nntile_sim.core.engine import Config
from nntile_sim.core.exact_small import exact_us
from nntile_sim.core.global_planner import schedule
from nntile_sim.core.scheduling.bounds import lower_bound_us
from test_global_planner import make_tasks


class TransferLowerBoundTests(TestCase):
    def test_continuous_writebacks(self):
        names = [f'a{i}' for i in range(100)]
        rows = ([[(h, 'W')] for h in names] + [[('X', 'W'), ('Y', 'W')]]
                + [[(h, 'R')] for h in names])
        tasks = make_tasks(rows, dict.fromkeys(names + ['X', 'Y'], 10))
        cfg = Config(20, 10, 1, chunk_size_bytes=10, compute_order='trace')
        self.assertAlmostEqual(lower_bound_us(tasks, cfg), 1103)
        result = schedule(tasks, cfg)
        self.assertAlmostEqual(result.makespan_us, 1103)
        transfers = sorted((e.start_us, e.end_us) for e in result.events if e.lane == 'D2H')
        self.assertEqual(len(transfers), 100)
        for i, (start, end) in enumerate(transfers):
            self.assertAlmostEqual(start, 1 + 10 * i)
            self.assertAlmostEqual(end, 11 + 10 * i)

    def test_overwrite_and_partial_slot(self):
        cfg = Config(8, 1, 0.25, chunk_size_bytes=4, compute_order='trace')
        sizes = {'A': 3, 'X': 5}
        for mode, expected in [('W', 3), ('RW', 18)]:
            tasks = make_tasks([[('A', 'W')], [('X', 'W')], [('A', mode)]], sizes)
            self.assertAlmostEqual(lower_bound_us(tasks, cfg), expected)
            self.assertAlmostEqual(float(exact_us(tasks, cfg)), expected)

    def test_bound_does_not_exceed_exact_optimum(self):
        for seed in range(100):
            with self.subTest(seed=seed):
                rng = Random(seed)
                cfg = Config(4, rng.choice([1, 2]), rng.choice([0.25, 1]),
                             chunk_size_bytes=2, compute_order='trace')
                sizes = {h: rng.randint(1, 2) for h in 'ABC'}
                rows = [[(h, rng.choice(['R', 'RW', 'W']))
                         for h in rng.sample('ABC', rng.randint(1, 2))]
                        for _ in range(6)]
                tasks = make_tasks(rows, sizes, [rng.randint(1, 4) for _ in rows])
                self.assertLessEqual(lower_bound_us(tasks, cfg),
                                     float(exact_us(tasks, cfg)) + 1e-6)
