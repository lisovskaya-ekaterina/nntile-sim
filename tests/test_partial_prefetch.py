from unittest import TestCase

from nntile_sim.core.engine import Config, Event
from nntile_sim.core.scheduling.bounds import lower_bound_us
from nntile_sim.core.scheduling.packing import pack
from nntile_sim.core.scheduling.partial_prefetch import (
    apply_prefetch_candidate, improve_prefetch, prefetch_candidates,
)
from nntile_sim.core.validation import require_valid
from nntile_sim.core.exact_small import exact_us
from test_global_planner import make_tasks


class PartialPrefetchTests(TestCase):
    def test_memory_window_for_two_inputs(self):
        cfg = Config(30, 1, 1, chunk_size_bytes=10, compute_order='trace')
        tasks = make_tasks([[('A', 'W'), ('B', 'W')], [('C', 'R'), ('D', 'R')]],
                           dict.fromkeys('ABCD', 10), [100, 1])
        self.assertAlmostEqual(lower_bound_us(tasks, cfg), 111)
        self.assertAlmostEqual(float(exact_us(tasks, cfg)), 111)

    def test_reload_evicted_input_during_later_compute(self):
        tasks = make_tasks([[('A', 'R')], [('P', 'W')], [('X', 'R')], [('A', 'R')]],
                           dict.fromkeys('APX', 10), [1, 100, 100, 1])
        cfg = Config(20, 1, 1, chunk_size_bytes=10, compute_order='trace')
        def compute(i):
            return Event('Compute', 'op', None, str(i), 0, tasks[i].duration_us, 0)
        stream = [Event('H2D', 'LOAD', 'A:0', None, 0, 10, 0), compute(0),
                  Event('Memory', 'ALLOC', 'P:0', None, 0, 0, 0), compute(1),
                  Event('Memory', 'DROP', 'P:0', None, 0, 0, 0),
                  Event('H2D', 'LOAD', 'X:0', None, 0, 10, 0), compute(2), compute(3)]
        baseline = pack(tasks, cfg, stream)
        require_valid(tasks, cfg, baseline)
        [edit] = prefetch_candidates(tasks, cfg, baseline)
        candidate = apply_prefetch_candidate(tasks, cfg, edit)
        require_valid(tasks, cfg, candidate)
        edits = []
        best = improve_prefetch(tasks, cfg, baseline, on_selected=edits.append)
        self.assertEqual(candidate, best)
        self.assertEqual(len(edits), 1)
        self.assertEqual((edits[0]['anchor_job_id'], edits[0]['target_job_id']), ('1', '2'))
        self.assertEqual(edits[0]['limit'], 1)
        self.assertEqual((edits[0]['moves'][0]['load'], edits[0]['moves'][0]['drop']), ('X:0', 'A:0'))
        self.assertTrue(edits[0]['moves'][0]['reload'])
        require_valid(tasks, cfg, best)
        self.assertAlmostEqual(baseline.makespan_us - best.makespan_us, 10)
