"""Evaluate Moni's rolling 6-hour z-score anomaly detector against static thresholds on NAB.

Follows two strict rules from the N4.7 evaluation plan:
1. Time-based minimum cold-start condition: instead of assuming Prometheus' 15 s
   sample count (>= 720 samples), the `[6h offset 10m]` baseline window requires
   at least `min_baseline_seconds` (3 hours = 10,800 s) of elapsed data coverage,
   so 5-minute NAB series and 15-second Prometheus series share identical time semantics.
2. Zero NAB dataset files committed to Git: reads an existing local NAB checkout
   (`--nab-dir`) or downloads the requested `realAWSCloudwatch` series on demand
   into `.runtime/nab-cache/` (`--fetch-cache`, gitignored).
"""

from __future__ import annotations

import argparse
from collections import deque
import csv
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import statistics
import sys
import urllib.request

NAB_RAW_BASE = "https://raw.githubusercontent.com/numenta/NAB/master"

DEFAULT_AWS_SERIES = (
    "realAWSCloudwatch/ec2_cpu_utilization_24ae8d.csv",
    "realAWSCloudwatch/ec2_cpu_utilization_5f5533.csv",
    "realAWSCloudwatch/ec2_cpu_utilization_825cc2.csv",
    "realAWSCloudwatch/ec2_cpu_utilization_ac20cd.csv",
    "realAWSCloudwatch/rds_cpu_utilization_cc0c53.csv",
    "realAWSCloudwatch/rds_cpu_utilization_e47b3b.csv",
    "realAWSCloudwatch/elb_request_count_8c0756.csv",
    "realAWSCloudwatch/ec2_network_in_257a54.csv",
)


@dataclass
class DetectorParams:
    recent_window_s: float = 300.0        # 5m recent mean
    baseline_window_s: float = 21600.0    # 6h baseline duration
    baseline_offset_s: float = 600.0      # offset 10m so onset does not pollute baseline
    min_baseline_s: float = 10800.0       # >= 3h elapsed time coverage (time-based cold start!)
    for_duration_s: float = 600.0         # sustained condition (`for: 10m` in anomaly.yml)
    z_threshold: float = 3.0
    cpu_stddev_floor: float = 2.0         # 0.02 ratio == 2.0 percentage points
    cpu_abs_delta: float = 15.0           # +15 percentage points above 6h baseline
    traffic_stddev_floor: float = 0.05
    traffic_rel_delta: float = 0.50       # > 50% shift vs 6h baseline
    static_cpu_threshold: float = 85.0    # HostHighCpu static 85%
    static_for_s: float = 180.0           # `for: 3m` in HostHighCpu
    episode_gap_s: float = 1800.0         # merge firing ticks < 30m apart into one alert episode


@dataclass
class EvalSummary:
    detector: str
    series_count: int
    gt_windows: int
    tp_windows: int
    fn_windows: int
    fp_episodes: int
    precision: float
    recall: float
    f1: float
    median_lag_minutes: float


def parse_nab_ts(raw: str) -> float:
    txt = raw.strip()
    if "." in txt:
        dt = datetime.strptime(txt, "%Y-%m-%d %H:%M:%S.%f")
    else:
        dt = datetime.strptime(txt, "%Y-%m-%d %H:%M:%S")
    return dt.replace(tzinfo=timezone.utc).timestamp()


def load_csv_series(path: Path) -> list[tuple[float, float]]:
    points: list[tuple[float, float]] = []
    with path.open("r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            points.append((parse_nab_ts(row["timestamp"]), float(row["value"])))
    points.sort(key=lambda item: item[0])
    return points


def infer_kind(series_key: str) -> str:
    lower = series_key.lower()
    if "cpu_utilization" in lower:
        return "cpu"
    return "traffic"


def run_zscore_detector(
    points: list[tuple[float, float]],
    *,
    kind: str = "cpu",
    params: DetectorParams = DetectorParams(),
) -> list[float]:
    """Return timestamps where Moni's time-based rolling 6h z-score detector fires."""
    recent_q: deque[tuple[float, float]] = deque()
    base_q: deque[tuple[float, float]] = deque()
    pending_pool: deque[tuple[float, float]] = deque()

    cond_since: float | None = None
    firing_ts: list[float] = []

    for ts, val in points:
        recent_q.append((ts, val))
        while recent_q and recent_q[0][0] < ts - params.recent_window_s:
            recent_q.popleft()

        pending_pool.append((ts, val))
        base_end = ts - params.baseline_offset_s
        base_start = base_end - params.baseline_window_s
        while pending_pool and pending_pool[0][0] <= base_end:
            base_q.append(pending_pool.popleft())
        while base_q and base_q[0][0] < base_start:
            base_q.popleft()

        # Time-based cold-start check: require >= min_baseline_s of elapsed coverage in base_q
        if len(base_q) < 2 or (base_q[-1][0] - base_q[0][0]) < params.min_baseline_s:
            cond_since = None
            continue

        avg5m = sum(v for _, v in recent_q) / len(recent_q)
        n_base = len(base_q)
        mean6h = sum(v for _, v in base_q) / n_base
        var6h = sum((v - mean6h) ** 2 for _, v in base_q) / n_base
        raw_std = math.sqrt(var6h)

        if kind == "cpu":
            std = max(raw_std, params.cpu_stddev_floor)
            z = (avg5m - mean6h) / std
            matched = (z > params.z_threshold) and ((avg5m - mean6h) > params.cpu_abs_delta)
        else:
            std = max(raw_std, params.traffic_stddev_floor)
            z = (avg5m - mean6h) / std
            matched = (
                abs(z) > params.z_threshold
                and mean6h > 0.2
                and abs(avg5m - mean6h) > params.traffic_rel_delta * mean6h
            )

        if matched:
            if cond_since is None:
                cond_since = ts
            if (ts - cond_since) >= params.for_duration_s:
                firing_ts.append(ts)
        else:
            cond_since = None

    return firing_ts


def run_static_detector(
    points: list[tuple[float, float]],
    *,
    kind: str = "cpu",
    params: DetectorParams = DetectorParams(),
    static_override: float | None = None,
) -> list[float]:
    """Return timestamps where a fixed static threshold rule fires."""
    if not points:
        return []
    if static_override is not None:
        threshold = static_override
    elif kind == "cpu":
        threshold = params.static_cpu_threshold
    else:
        # Fixed static threshold derived from initial 6h calibration ceiling (2.5x initial mean)
        t_init_end = points[0][0] + params.baseline_window_s
        init_vals = [v for t, v in points if t <= t_init_end] or [points[0][1]]
        threshold = max(0.2, (sum(init_vals) / len(init_vals)) * 2.5)

    recent_q: deque[tuple[float, float]] = deque()
    cond_since: float | None = None
    firing_ts: list[float] = []

    for ts, val in points:
        recent_q.append((ts, val))
        while recent_q and recent_q[0][0] < ts - 120.0:  # 2m rate window matching HostHighCpu
            recent_q.popleft()
        avg2m = sum(v for _, v in recent_q) / len(recent_q)
        if avg2m > threshold:
            if cond_since is None:
                cond_since = ts
            if (ts - cond_since) >= params.static_for_s:
                firing_ts.append(ts)
        else:
            cond_since = None
    return firing_ts


def group_episodes(firing_ts: list[float], gap_s: float) -> list[tuple[float, float]]:
    if not firing_ts:
        return []
    episodes: list[tuple[float, float]] = []
    start = prev = firing_ts[0]
    for ts in firing_ts[1:]:
        if (ts - prev) <= gap_s:
            prev = ts
        else:
            episodes.append((start, prev))
            start = prev = ts
    episodes.append((start, prev))
    return episodes


def score_series(
    firing_ts: list[float],
    windows: list[tuple[float, float]],
    *,
    exact_points: list[float] | None = None,
    episode_gap_s: float = 1800.0,
) -> tuple[int, int, int, list[float]]:
    """Score one series against NAB ground-truth windows and exact anomaly timestamps.

    Returns `(tp_windows, fn_windows, fp_episodes, detection_lags_seconds)`.
    """
    tp = 0
    fn = 0
    lags: list[float] = []
    for idx, (w_start, w_end) in enumerate(windows):
        hits = [ts for ts in firing_ts if w_start <= ts <= w_end]
        if hits:
            tp += 1
            onset = w_start
            if exact_points and idx < len(exact_points) and w_start <= exact_points[idx] <= w_end:
                onset = exact_points[idx]
            post_onset_hits = [ts for ts in hits if ts >= onset]
            first_hit = post_onset_hits[0] if post_onset_hits else hits[0]
            lags.append(max(0.0, first_hit - onset))
        else:
            fn += 1

    episodes = group_episodes(firing_ts, episode_gap_s)
    fp = 0
    for ep_start, ep_end in episodes:
        overlaps_any = any(not (ep_end < w_start or ep_start > w_end) for w_start, w_end in windows)
        if not overlaps_any:
            fp += 1
    return tp, fn, fp, lags


def aggregate_scores(
    detector_name: str,
    per_series_results: list[tuple[int, int, int, list[float]]],
) -> EvalSummary:
    tp = sum(r[0] for r in per_series_results)
    fn = sum(r[1] for r in per_series_results)
    fp = sum(r[2] for r in per_series_results)
    all_lags = [lag for r in per_series_results for lag in r[3]]
    precision = round(tp / (tp + fp), 4) if (tp + fp) > 0 else 0.0
    recall = round(tp / (tp + fn), 4) if (tp + fn) > 0 else 0.0
    f1 = round((2 * precision * recall) / (precision + recall), 4) if (precision + recall) > 0 else 0.0
    med_lag_min = round(statistics.median(all_lags) / 60.0, 2) if all_lags else 0.0
    return EvalSummary(
        detector=detector_name,
        series_count=len(per_series_results),
        gt_windows=tp + fn,
        tp_windows=tp,
        fn_windows=fn,
        fp_episodes=fp,
        precision=precision,
        recall=recall,
        f1=f1,
        median_lag_minutes=med_lag_min,
    )


def ensure_nab_cached(cache_dir: Path, series_keys: tuple[str, ...] = DEFAULT_AWS_SERIES) -> Path:
    """Download required NAB files on demand into `.runtime/nab-cache` (never tracked in Git)."""
    for label_file in ("labels/combined_windows.json", "labels/combined_labels.json"):
        dest_lbl = cache_dir / label_file
        if not dest_lbl.is_file():
            dest_lbl.parent.mkdir(parents=True, exist_ok=True)
            url = f"{NAB_RAW_BASE}/{label_file}"
            with urllib.request.urlopen(url, timeout=20) as resp:
                dest_lbl.write_bytes(resp.read())

    for key in series_keys:
        dest = cache_dir / "data" / key
        if not dest.is_file():
            dest.parent.mkdir(parents=True, exist_ok=True)
            url = f"{NAB_RAW_BASE}/data/{key}"
            with urllib.request.urlopen(url, timeout=20) as resp:
                dest.write_bytes(resp.read())
    return cache_dir


def evaluate_nab_directory(
    nab_dir: Path,
    *,
    series_keys: tuple[str, ...] = DEFAULT_AWS_SERIES,
    params: DetectorParams = DetectorParams(),
) -> list[EvalSummary]:
    labels_file = nab_dir / "labels/combined_windows.json"
    raw_windows = json.loads(labels_file.read_text(encoding="utf-8"))
    exact_file = nab_dir / "labels/combined_labels.json"
    raw_exact = json.loads(exact_file.read_text(encoding="utf-8")) if exact_file.is_file() else {}

    z_results = []
    static_results = []

    for key in series_keys:
        csv_path = nab_dir / "data" / key
        if not csv_path.is_file():
            continue
        points = load_csv_series(csv_path)
        win_pairs = [(parse_nab_ts(w[0]), parse_nab_ts(w[1])) for w in raw_windows.get(key, [])]
        exact_pts = [parse_nab_ts(ts) for ts in raw_exact.get(key, [])]
        kind = infer_kind(key)

        z_fires = run_zscore_detector(points, kind=kind, params=params)
        s_fires = run_static_detector(points, kind=kind, params=params)

        z_results.append(score_series(z_fires, win_pairs, exact_points=exact_pts, episode_gap_s=params.episode_gap_s))
        static_results.append(score_series(s_fires, win_pairs, exact_points=exact_pts, episode_gap_s=params.episode_gap_s))

    return [
        aggregate_scores("moni_zscore_6h", z_results),
        aggregate_scores("static_threshold", static_results),
    ]


def render_markdown(summaries: list[EvalSummary]) -> str:
    lines = [
        "| Bộ phát hiện | Số chuỗi | Cửa sổ lỗi chuẩn | TP | FN | FP (đợt) | Precision | Recall | F1 | Độ trễ trung vị (phút) |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for s in summaries:
        lines.append(
            f"| `{s.detector}` | {s.series_count} | {s.gt_windows} | {s.tp_windows} | "
            f"{s.fn_windows} | {s.fp_episodes} | {s.precision:.3f} | {s.recall:.3f} | "
            f"{s.f1:.3f} | {s.median_lag_minutes:.2f} |"
        )
    return "\n".join(lines) + "\n"


def write_csv(summaries: list[EvalSummary], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = list(EvalSummary.__dataclass_fields__.keys())
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        for s in summaries:
            writer.writerow(asdict(s))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nab-dir", type=Path, default=None, help="Path to local NAB checkout (containing data/ and labels/)")
    parser.add_argument(
        "--fetch-cache",
        type=Path,
        nargs="?",
        const=Path(".runtime/nab-cache"),
        default=None,
        help="Download required NAB realAWSCloudwatch files into gitignored cache dir (default: .runtime/nab-cache)",
    )
    parser.add_argument("--for-minutes", type=float, default=10.0, help="Sustained anomaly persistence in minutes (default: 10)")
    parser.add_argument("--cpu-abs-delta", type=float, default=15.0, help="Minimum CPU percentage-point rise over 6h mean (default: 15.0)")
    parser.add_argument("--csv-out", type=Path, default=None)
    parser.add_argument("--md-out", type=Path, default=None)
    args = parser.parse_args()

    if args.nab_dir is not None:
        nab_dir = args.nab_dir
    elif args.fetch_cache is not None:
        nab_dir = ensure_nab_cached(args.fetch_cache)
    else:
        raise SystemExit("Pass either --nab-dir <local-NAB-path> or --fetch-cache [.runtime/nab-cache]")

    params = DetectorParams(
        for_duration_s=max(0.0, args.for_minutes * 60.0),
        cpu_abs_delta=max(0.0, args.cpu_abs_delta),
    )
    summaries = evaluate_nab_directory(nab_dir, params=params)
    if args.csv_out is not None:
        write_csv(summaries, args.csv_out)
    md = render_markdown(summaries)
    if args.md_out is not None:
        args.md_out.parent.mkdir(parents=True, exist_ok=True)
        args.md_out.write_text(md, encoding="utf-8")
    sys.stdout.write(md)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
