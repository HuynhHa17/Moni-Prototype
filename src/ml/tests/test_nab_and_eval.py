"""Unit tests for src/ml/eval/ (NAB, Moni-NAB, lead-time, quiet FP, and ETA accuracy)."""

from __future__ import annotations

import pathlib
import sys
import unittest
import numpy as np

ML_DIR = pathlib.Path(__file__).resolve().parents[1]
if str(ML_DIR) not in sys.path:
    sys.path.insert(0, str(ML_DIR))

from eval.false_positives import compute_quiet_seconds, evaluate_quiet_episodes  # noqa: E402
from eval.forecast_eval import evaluate_eta_forecasters  # noqa: E402
from eval.lead_time import EpisodeRecord, measure_trial_from_episodes, summarize_lead_times  # noqa: E402
from eval.moni_nab import LabSeries, TestWindow, evaluate_moni_nab  # noqa: E402
from eval.nab import aggregate_nab, rising_edges, score_detections  # noqa: E402
from eval.run_nab import run_reference_suite  # noqa: E402
from models.baseline import OlsPredictLinear  # noqa: E402
from models.forecaster import TheilSenConfig, TheilSenForecaster  # noqa: E402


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
        series = LabSeries(key="host_cpu:workload-vm2", timestamps=ts, values=ys)
        tw = [TestWindow(scenario="cpu-anomaly", started_at=20 * 60.0, ended_at=30 * 60.0)]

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

    def test_lead_time_measures_seconds_before_static_rule(self):
        episodes = [
            EpisodeRecord("ServiceMultimodalAnomaly", starts_at=1090.0, host="workload-vm2", service="postgres"),
            EpisodeRecord("WorkloadDatabaseDown", starts_at=1275.0, host="workload-vm2", service="postgres"),
        ]
        tr = measure_trial_from_episodes("db-degrade", 1000.0, 1400.0, episodes)
        self.assertEqual(tr.lead_seconds, 185.0)
        summary = summarize_lead_times([tr])
        self.assertEqual(summary["db-degrade"]["median_lead_s"], 185.0)

        # Post-trial cooldown/restart alert firing 250s after demo.sh stop must NOT attach to old trial
        late_restart_ep = [
            EpisodeRecord("FilesystemAlmostFull", starts_at=1227.0, host="workload-vm2"),
            EpisodeRecord("DiskExhaustionForecast", starts_at=1850.0, host="workload-vm2"),
        ]
        tr_old = measure_trial_from_episodes("disk-full-slow", 1000.0, 1600.0, late_restart_ep)
        self.assertIsNone(tr_old.ml_fired_at)
        self.assertIsNone(tr_old.lead_seconds)

    def test_quiet_period_subtracts_test_windows_and_scales_to_24h(self):
        start_s, end_s = 0.0, 48 * 3600.0
        excluded = [(10 * 3600.0, 12 * 3600.0)]  # 2h test window -> 46h quiet
        self.assertAlmostEqual(compute_quiet_seconds(start_s, end_s, excluded), 46 * 3600.0)

        rep = evaluate_quiet_episodes(
            start_s,
            end_s,
            {
                "HostCpuSeasonalAnomaly": [11 * 3600.0],   # inside test window -> ignored
                "CpuUsageAnomaly": [5 * 3600.0, 30 * 3600.0],  # 2 real FPs in 46h
            },
            excluded_windows=excluded,
        )
        self.assertEqual(rep.by_detector["HostCpuSeasonalAnomaly"]["fp_count"], 0)
        self.assertEqual(rep.by_detector["CpuUsageAnomaly"]["fp_count"], 2)
        self.assertAlmostEqual(rep.by_detector["CpuUsageAnomaly"]["fp_per_24h"], round(2 * 24 / 46, 3))

    def test_forecast_eval_shows_theil_sen_beats_ols_on_jittered_ramp_and_burst(self):
        ts = np.arange(0.0, 50.0, 1.0) * 60.0
        ramp_start = 15.0 * 60.0
        # True steady fill from 0.40 to 0.96, plus one mid-ramp cache spike at t=26m
        ys = np.where(ts < ramp_start, 0.40, 0.40 + 0.02 * ((ts - ramp_start) / 60.0))
        ys[26] = 0.82  # temporary spike that corrupts OLS slope

        b_ts = np.arange(0.0, 25.0, 1.0) * 60.0
        b_ys = np.full(25, 0.45)
        b_ys[12:14] = [0.60, 0.68]

        ols = OlsPredictLinear(window_s=900.0, floor_value=0.30)
        ts_fc = TheilSenForecaster(TheilSenConfig(short_window_s=900.0, long_window_s=3600.0, floor_value=0.30))
        out = evaluate_eta_forecasters(
            ts,
            ys,
            ramp_start,
            {
                "ols": lambda t, y, now, tgt: ols.predict_at(t, y, now, tgt)[1],
                "theil_sen": lambda t, y, now, tgt: ts_fc.predict_at(t, y, now, tgt).eta_seconds,
            },
            target=0.90,
            checkpoint_fractions=(0.50, 0.65, 0.80),
            burst_timestamps=b_ts,
            burst_values=b_ys,
            alert_horizon_s=7200.0,
        )
        self.assertLess(out["theil_sen"].mae_s, out["ols"].mae_s)
        self.assertEqual(out["theil_sen"].burst_false_alarms, 0)
        self.assertGreater(out["ols"].burst_false_alarms, 0)

    def test_reference_suite_self_check_passes(self):
        rep = run_reference_suite()
        self.assertNotIn("gpu-overheat", rep["lead_time"])
        self.assertGreater(rep["moni_nab"]["step2_metric_plus_loki"]["standard"], rep["moni_nab"]["step1_metric_only"]["standard"])
        self.assertGreater(rep["moni_nab"]["step1_metric_only"]["standard"], rep["moni_nab"]["zscore_6h"]["standard"])
        self.assertGreater(rep["lead_time"]["disk-full-slow"]["median_lead_s"], 180.0)
        self.assertGreater(rep["lead_time"]["mem-leak"]["median_lead_s"], 180.0)
        self.assertGreater(rep["lead_time"]["db-degrade"]["median_lead_s"], 120.0)


if __name__ == "__main__":
    unittest.main()


class HonestBaselineTests(unittest.TestCase):
    """ML-03: the report must carry the baselines a reviewer will ask about, not only z-score 6h."""

    @classmethod
    def setUpClass(cls):
        from eval.run_nab import run_reference_suite
        cls.report = run_reference_suite()

    def test_reference_suite_reports_logql_and_predict_linear_baselines(self):
        for name in ("static_plus_logql", "predict_linear_15m", "step1_plus_logql"):
            with self.subTest(detector=name):
                self.assertIn(name, self.report["moni_nab"])

    def test_cli_has_out_flag_for_saving_live_reports(self):
        from pathlib import Path
        cli = (Path(__file__).resolve().parents[1] / "eval" / "cli.py").read_text(encoding="utf-8")
        self.assertIn('"--out"', cli)
        self.assertIn('"trials_per_scenario"', cli)


class TrialExplainTests(unittest.TestCase):
    """ML-04: live 19/12 ML caught db-degrade 1/3; each miss must say whether the model was ready."""

    def test_explain_trials_reports_delays_carry_over_and_model_state(self):
        import numpy as np
        import eval.cli as cli
        from eval.lead_time import EpisodeRecord, LeadTimeTrial
        from eval.moni_nab import TestWindow

        def fake_range(url, expr, lo, hi, step_s=60):
            ts = np.array([lo, hi])
            if "model_ready" in expr:
                return [({}, ts, np.array([0.0, 0.0]))]
            if expr.startswith("min("):
                return [({}, ts, np.array([900.0, 300.0]))]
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
        self.assertEqual(row["log_err_per_min_max"], 7.5)

    def test_live_eval_compares_step2_with_a_predict_linear_variant(self):
        from pathlib import Path
        cli = (Path(__file__).resolve().parents[1] / "eval" / "cli.py").read_text(encoding="utf-8")
        self.assertIn('"step2_predict_linear"', cli)
        self.assertIn('"trial_details"', cli)


class FixedWindowAndTrialRulesTests(unittest.TestCase):
    """ML-05: two runs 6 minutes apart gave z-score 9.9 vs 20.1; trials 1.6 s long, overlapping
    (disk-full-slow and mem-leak 10 s apart) or run while model_ready=0 were scored as misses."""

    def test_invalid_trials_are_excluded_with_a_reason(self):
        import eval.cli as cli
        from eval.moni_nab import TestWindow
        windows = [
            TestWindow("db-degrade", 0.0, 1.6, "short"),
            TestWindow("db-degrade", 600.0, 1066.0, "cold"),
            TestWindow("disk-full-slow", 1500.0, 1805.0, "a"),
            TestWindow("mem-leak", 1510.0, 1812.0, "b"),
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

    def test_when_parses_utc_iso_and_epoch(self):
        import eval.cli as cli
        self.assertEqual(cli._parse_when("2026-12-19T09:00:00Z"), 1797670800.0)
        self.assertEqual(cli._parse_when("1797670800"), 1797670800.0)
        self.assertIsNone(cli._parse_when(None))

    def test_cli_exposes_fixed_window_and_walk_forward_flags(self):
        from pathlib import Path
        cli = (Path(__file__).resolve().parents[1] / "eval" / "cli.py").read_text(encoding="utf-8")
        for flag in ('"--start"', '"--end"', '"--train-until"'):
            self.assertIn(flag, cli)
