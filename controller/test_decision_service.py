import sys
import unittest
from unittest.mock import Mock
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import decision_service as ds


class DecisionServiceTests(unittest.TestCase):

    def setUp(self):
        ds.junction_states.clear()
        self.producer = Mock()
        self.producer.send.return_value.get.return_value = None

    def metric(self, window, queue=12, waiting=35, run="test_run", junction="J1"):
        return {
            "window_end": f"2026-12-10T10:30:{window:02d}.000Z",
            "run_id": run,
            "junction_id": junction,
            "avg_queue_length": queue,
            "avg_waiting_time": waiting
        }

    def test_high_requires_three_unique_windows(self):
        for window in (10, 10, 15):
            ds.process_metric(self.metric(window), self.producer)

        self.assertEqual(self.producer.send.call_count, 0)

        ds.process_metric(self.metric(20), self.producer)

        self.assertEqual(self.producer.send.call_count, 1)
    
    def test_minimum_control_interval(self):
        # İlk üç HIGH penceresi ilk komutu oluşturmalı.
        for window in (10, 15, 20):
            ds.process_metric(self.metric(window), self.producer)

        self.assertEqual(self.producer.send.call_count, 1)

        # Farklı seviyeye geçiş için iki MEDIUM penceresi gönder.
        ds.process_metric(
            self.metric(25, queue=6, waiting=15),
            self.producer
        )
        ds.process_metric(
            self.metric(30, queue=6, waiting=15),
            self.producer
        )

        # Minimum süre dolmadığı için ikinci komut gönderilmemeli.
        self.assertEqual(self.producer.send.call_count, 1)

    def test_runs_are_independent(self):
        ds.process_metric(self.metric(10, run="run_a"), self.producer)
        ds.process_metric(self.metric(15, run="run_b"), self.producer)

        self.assertEqual(self.producer.send.call_count, 0)
        self.assertEqual(len(ds.junction_states), 2)

    def test_hysteresis_high_to_medium(self):
        result = ds.apply_hysteresis(
            "MEDIUM", "HIGH", 8.5, 27
        )
        self.assertEqual(result, "HIGH")

        result = ds.apply_hysteresis(
            "MEDIUM", "HIGH", 7, 20
        )
        self.assertEqual(result, "MEDIUM")

    def test_hysteresis_medium_to_low(self):
        result = ds.apply_hysteresis(
            "LOW", "MEDIUM", 2.5, 8
        )
        self.assertEqual(result, "MEDIUM")

        result = ds.apply_hysteresis(
            "LOW", "MEDIUM", 1, 5
        )
        self.assertEqual(result, "LOW")


if __name__ == "__main__":
    unittest.main(verbosity=2)
