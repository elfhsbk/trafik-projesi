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

    
    def test_classification_threshold_boundaries(self):
        # Tam LOW sınırları LOW olmalı.
        self.assertEqual(ds.classify_traffic(3, 10), "LOW")

        # LOW sınırının aşılması MEDIUM olmalı.
        self.assertEqual(ds.classify_traffic(3.1, 10), "MEDIUM")
        self.assertEqual(ds.classify_traffic(3, 10.1), "MEDIUM")

        # Tam MEDIUM üst sınırları MEDIUM olmalı.
        self.assertEqual(ds.classify_traffic(9, 29), "MEDIUM")

        # MEDIUM sınırının aşılması HIGH olmalı.
        self.assertEqual(ds.classify_traffic(9.1, 29), "HIGH")
        self.assertEqual(ds.classify_traffic(9, 29.1), "HIGH")

    def test_high_candidate_resets_when_level_changes(self):
        # İlk HIGH penceresi.
        ds.process_metric(
            self.metric(10, queue=12, waiting=35),
            self.producer
        )

        state = ds.junction_states["test_run|J1"]
        self.assertEqual(state.consecutive_windows, 1)
        self.assertEqual(state.candidate_level, "HIGH")

        # MEDIUM gelince HIGH sayacı sıfırlanmalı.
        # MEDIUM kendi ilk aday penceresi olarak sayılmalı.
        ds.process_metric(
            self.metric(15, queue=6, waiting=15),
            self.producer
        )

        self.assertEqual(state.consecutive_windows, 1)
        self.assertEqual(state.candidate_level, "MEDIUM")

        # Yeni HIGH serisi tekrar 1'den başlamalı.
        ds.process_metric(
            self.metric(20, queue=12, waiting=35),
            self.producer
        )

        self.assertEqual(state.consecutive_windows, 1)
        self.assertEqual(state.candidate_level, "HIGH")
        self.assertEqual(self.producer.send.call_count, 0)

    def test_queue_and_waiting_thresholds_are_independent(self):
        # Kuyruk HIGH eşiğini aşarsa bekleme düşük olsa da HIGH.
        self.assertEqual(
            ds.classify_traffic(10, 5),
            "HIGH"
        )

        # Bekleme HIGH eşiğini aşarsa kuyruk düşük olsa da HIGH.
        self.assertEqual(
            ds.classify_traffic(2, 35),
            "HIGH"
        )

        # İki değer de LOW sınırındaysa LOW.
        self.assertEqual(
            ds.classify_traffic(2, 5),
            "LOW"
        )

    def test_duplicate_window_does_not_increase_candidate(self):
        metric = self.metric(10, queue=12, waiting=35)
        ds.process_metric(metric, self.producer)
        ds.process_metric(metric, self.producer)

        state = ds.junction_states["test_run|J1"]

        self.assertEqual(state.consecutive_windows, 1)
        self.assertEqual(self.producer.send.call_count, 0)



if __name__ == "__main__":
    unittest.main(verbosity=2)
