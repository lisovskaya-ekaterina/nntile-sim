"""The independent checker must reject corrupted planner output."""
from dataclasses import replace
from unittest import TestCase

from nntile_sim.core.engine import Config, Event, SimulationResult
from nntile_sim.model import Access, Task
from scripts.validate_global_planner import validate


class ValidatorTests(TestCase):
    def setUp(self):
        self.cfg = Config(4, 1, 2, chunk_size_bytes=4, compute_order="trace")
        self.tasks = [
            Task(str(i), "op", (), (Access("A", 4, mode),),
                 i * 1e-6, (i + 1) * 1e-6, i, ())
            for i, mode in enumerate(("RW", "R"))
        ]
        self.events = [
            Event("H2D", "LOAD", "A:0", None, 0, 4, 4),
            Event("Compute", "op", None, "0", 4, 5, 4),
            Event("Compute", "op", None, "1", 5, 6, 4),
            Event("D2H", "UNLOAD", "A:0", None, 6, 8, 4),
        ]

    def errors(self, events, h2d=4):
        result = SimulationResult(events, 8, 4, h2d, 4, 2)
        return validate(self.tasks, self.cfg, result)[0]

    def test_reference(self):
        self.assertEqual(self.errors(self.events), [])

    def test_order(self):
        load, first, second, save = self.events
        self.assertTrue(any("order violation" in e for e in self.errors([
            load, replace(first, job_id="1"), replace(second, job_id="0"), save,
        ])))

    def test_short_operations(self):
        for i in (0, 1, 3):
            with self.subTest(lane=self.events[i].lane):
                events = self.events.copy()
                events[i] = replace(events[i], start_us=events[i].end_us - 0.25)
                self.assertTrue(any("duration mismatch" in e for e in self.errors(events)))

    def test_read_requires_valid_gpu_data(self):
        events = self.events.copy()
        events[0] = replace(events[0], lane="Memory", action="ALLOC", end_us=0)
        self.assertTrue(any("reads unavailable value" in e for e in self.errors(events, h2d=0)))
