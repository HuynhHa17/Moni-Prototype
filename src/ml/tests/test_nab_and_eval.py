"""Unit tests for src/ml/eval/ (NAB, Moni-NAB ablation, lead-time, quiet FP, and honest baselines)."""

from __future__ import annotations

import pathlib
import sys
import unittest
import numpy as np

ML_DIR = pathlib.Path(__file__).resolve().parents[1]
if str(ML_DIR) not in sys.path:
    sys.path.insert(0, str(ML_DIR))

from eval.false_positives import compute_quiet_seconds, evaluate_quiet_episodes  # noqa: E402
from eval.lead_time import EpisodeRecord, measure_trial_from_episodes, summarize_lead_times  # noqa: E402
from eval.moni_nab import LabSeries, TestWindow, evaluate_moni_nab  # noqa: E402
from eval.nab import aggregate_nab, rising_edges, score_detections  # noqa: E402
from eval.run_nab import run_reference_suite  # noqa: E402


class NabScoringTests(unittest.TestCase):
    def test_null_and_perfect_detectors_normalize_to_0_and_100(self):
        windows = [(1000.0, 1600.0), (5000.0, 5600.0)]
        null_trace = score_detections([], windows, profile="standard")
        perf_trace = score_detections([1000.0, 5000.0], windows, profile="standard")

        self.assertEqual(aggregate_nab([null_trace], "standard").normalized_score, 0.0)
        self.assertEqual(aggregate_nab([perf_trace], "standard").normalized_score, 100.0)

    def test_early_detection_scores_strictly_higher_than_late_detection(self):
        windows = [(1000.0, 2000.0)]
        early = score_detections([1050.0], windows, "standard")
        late = score_detections([1900.0], windows, "standard")
        self.assertGreater(early.raw_score, late.raw_score)
        self.assertGreater(late.raw_score, 0.0)

    def test_multiple_hits_in_same_window_count_once_without_fp_penalty(self):
        windows = [(1000.0, 2000.0)]
        single = score_detections([1100.0], windows, "standard")
        multi = score_detections([1100.0, 1300.0, 1800.0], windows, "standard")
        self.assertAlmostEqual(single.raw_score, multi.raw_score, places=6)
        self.assertEqual(multi.fp_detections, 0)

    def test_profiles_weight_fp_and_fn_as_defined_by_nab(self):
        windows = [(1000.0, 1600.0)]
        fp_std = score_detections([500.0], windows, "standard")
        fp_low = score_detections([500.0], windows, "reward_low_FP")
        self.assertLess(fp_low.raw_score, fp_std.raw_score)

        fn_std = score_detections([], windows, "standard")
        fn_low = score_detections([], windows, "reward_low_FN")
        self.assertAlmostEqual(fn_low.raw_score, 2.0 * fn_std.raw_score, places=6)

    def test_rising_edges_debounces_held_firing_episodes(self):
        ts = [10.0, 20.0, 30.0, 40.0, 50.0, 60.0]
        firing = [False, True, True, False, True, True]
        self.assertEqual(rising_edges(ts, firing), [20.0, 50.0])


class MoniNabAndMetricsTests(unittest.TestCase):
    def test_moni_nab_auto_labels_from_test_windows(self):
        ts = np.arange(0.0, 3600.0, 60.0)
        ys = np.zeros_like(ts)
        ys[20:30] = 1.0
        series = LabSeries(key="service:workload-vm2:postgres", timestamps=ts, values=ys)
        tw = [TestWindow(scenario="db-degrade", started_at=20 * 60.0, ended_at=30 * 60.0)]

        res = evaluate_moni_nab(
            [series],
            tw,
            {
                "oracle": lambda s: s.values > 0.5,
                "silent": lambda s: np.zeros(len(s.timestamps), dtype=bool),
            },
        )
        self.assertEqual(res["oracle"]["standard"].normalized_score, 100.0)
        self.assertEqual(res["silent"]["standard"].normalized_score, 0.0)

    def test_lead_time_measures_seconds_before_static_rule_and_ignores_post_trial_cooldown(self):
        episodes = [
            EpisodeRecord("ServiceMultimodalAnomaly", starts_at=1090.0, host="workload-vm2", service="postgres"),
            EpisodeRecord("WorkloadDatabaseDown", starts_at=1275.0, host="workload-vm2", service="postgres"),
        ]
        tr = measure_trial_from_episodes("db-degrade", 1000.0, 1400.0, episodes)
        self.assertEqual(tr.lead_seconds, 185.0)
        summary = summarize_lead_times([tr])
        self.assertEqual(summary["db-degrade"]["median_lead_s"], 185.0)

        late_restart_ep = [
            EpisodeRecord("WorkloadDatabaseDown", starts_at=1227.0, host="workload-vm2"),
            EpisodeRecord("ServiceMultimodalAnomaly", starts_at=1850.0, host="workload-vm2"),
        ]
        tr_old = measure_trial_from_episodes("db-degrade", 1000.0, 1600.0, late_restart_ep)
        self.assertIsNone(tr_old.ml_fired_at)
        self.assertIsNone(tr_old.lead_seconds)

    def test_quiet_period_subtracts_test_windows_and_scales_to_24h(self):
        start_s, end_s = 0.0, 48 * 3600.0
        excluded = [(10 * 3600.0, 12 * 3600.0)]
        self.assertAlmostEqual(compute_quiet_seconds(start_s, end_s, excluded), 46 * 3600.0)

        rep = evaluate_quiet_episodes(
            start_s,
            end_s,
            {
                "ServiceMultimodalAnomaly": [11 * 3600.0],
                "CpuUsageAnomaly": [5 * 3600.0, 30 * 3600.0],
            },
            excluded_windows=excluded,
        )
        self.assertEqual(rep.by_detector["ServiceMultimodalAnomaly"]["fp_count"], 0)
        self.assertEqual(rep.by_detector["CpuUsageAnomaly"]["fp_count"], 2)
        self.assertAlmostEqual(rep.by_detector["CpuUsageAnomaly"]["fp_per_24h"], round(2 * 24 / 46, 3))

    def test_reference_suite_self_check_passes(self):
        rep = run_reference_suite()
        self.assertNotIn("gpu-overheat", rep["lead_time"])
        self.assertGreater(rep["moni_nab"]["iforest_multimodal"]["standard"], rep["moni_nab"]["iforest_metric_only"]["standard"])
        self.assertGreater(rep["moni_nab"]["iforest_multimodal"]["standard"], rep["moni_nab"]["static_plus_logql"]["standard"])
        self.assertGreater(rep["moni_nab"]["iforest_multimodal"]["standard"], rep["moni_nab"]["zscore_6h"]["standard"])
        self.assertGreater(rep["lead_time"]["db-degrade"]["median_lead_s"], 120.0)


class HonestBaselineAndExplainTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.report = run_reference_suite()

    def test_reference_suite_reports_logql_and_metric_only_iforest_ablations(self):
        for name in ("zscore_6h", "static_plus_logql", "iforest_metric_only", "iforest_multimodal"):
            with self.subTest(detector=name):
                self.assertIn(name, self.report["moni_nab"])

    def test_explain_trials_and_exclusion_rules(self):
        import eval.cli as cli
        from eval.lead_time import LeadTimeTrial

        def fake_range(url, expr, lo, hi, step_s=60):
            ts = np.array([lo, hi])
            if "model_ready" in expr:
                return [({}, ts, np.array([0.0, 0.0]))]
            if "iforest_score" in expr:
                return [({}, ts, np.array([0.45, 0.52]))]
            return [({}, ts, np.array([1.0, 7.5]))]

        orig = cli._fetch_prom_range
        cli._fetch_prom_range = fake_range
        try:
            tw = TestWindow("db-degrade", 1000.0, 1300.0, "demo-x")
            tr = LeadTimeTrial("db-degrade", 1000.0, 1300.0, None, 1240.0)
            eps = [EpisodeRecord("ServiceMultimodalAnomaly", 850.0, "workload-vm2", "postgres")]
            rows = cli.explain_trials("http://p", [tr], [tw], eps)
        finally:
            cli._fetch_prom_range = orig

        row = rows[0]
        self.assertIsNone(row["ml_delay_s"])
        self.assertEqual(row["static_delay_s"], 240.0)
        self.assertEqual(row["ml_already_firing_before"], ["ServiceMultimodalAnomaly"])
        self.assertEqual(row["model_ready_max"], 0.0)
        self.assertEqual(row["iforest_score_max"], 0.52)

        windows = [
            TestWindow("db-degrade", 0.0, 1.6, "short"),
            TestWindow("db-degrade", 600.0, 1066.0, "cold"),
            TestWindow("db-degrade", 1500.0, 1805.0, "a"),
            TestWindow("container-oom", 1510.0, 1812.0, "b"),
            TestWindow("db-degrade", 3000.0, 3276.0, "ok"),
        ]
        details = [{"model_ready_max": 0.0}, {"model_ready_max": 0.0}, {"model_ready_max": 1.0},
                   {"model_ready_max": 1.0}, {"model_ready_max": 1.0}]
        why = cli.trial_exclusion_reasons(windows, details)
        self.assertIn("ngắn hơn", why[0])
        self.assertIn("chưa sẵn sàng", why[1])
        self.assertIn("chồng", why[2])
        self.assertIn("chồng", why[3])
        self.assertEqual(why[4], "")

        self.assertEqual(cli._parse_when("2026-12-19T09:00:00Z"), 1797670800.0)
        self.assertEqual(cli._parse_when("1797670800"), 1797670800.0)
        self.assertIsNone(cli._parse_when(None))


if __name__ == "__main__":
    unittest.main()
