"""Measure the baseline window from Prometheus for evidence/baseline.md (BAK-07).

Reads `/api/v1/query_range` over the window (step 60s by default) and reports, per
series (host / role / job), min / p50 / p95 / p99 / max / mean / stddev. Thresholds and
`for:` are never typed here: they are read from the rule files by alert name (L10).

- HTTP signals are per shop role on EC2 (catalog / order / payment).
- z-score signals also report the minutes with |z| > 3 (the anomaly rules' bound).
- Alerts are counted in episodes: one episode = consecutive firing samples of one
  label set, so one alert firing for 30 minutes counts once, not 30 times.
- Test windows recorded by eval_benchmark.py / demo.sh (view `test_window_ranges`, the
  same bounds as `incidents_labeled`) are read from the Engine database and dropped from
  every statistic. `--exclude START/END` (repeatable) adds hand-run tests that were not
  recorded. If the database cannot be read the run stops, unless `--no-db-windows`.
- Missing data is reported as NA, never as 0 (L8).
- `--csv-out` is the raw series (one column per series, one row per step): input for EVAL-B.
"""

from __future__ import annotations

import argparse
import csv
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import re
import subprocess
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[2]
RULES_DIR = ROOT / "deploy/vm1-monitoring/prometheus/rules"
Z_BOUND = 3.0


@dataclass(frozen=True)
class SignalQuery:
    signal_id: str
    title: str
    unit: str
    promql: str
    rules: tuple[str, ...] = ()
    count_above: float | None = None  # report minutes with |value| > count_above
    count_label: str = ""


SIGNALS: tuple[SignalQuery, ...] = (
    # Hosts: every host that node-exporter reports (names come from the targets, not from here).
    SignalQuery("cpu_pct", "CPU", "%", "100 * max by (host) (node:cpu_usage_ratio:rate2m)",
                ("HostHighCpu", "CpuUsageAnomaly")),
    SignalQuery("ram_pct", "RAM", "%", "100 * max by (host) (node:memory_usage_ratio)", ("HostHighMemory",)),
    SignalQuery("disk_pct", "Disk đầy nhất", "%", "100 * max by (host) (node:filesystem_usage_ratio)",
                ("FilesystemAlmostFull",)),
    SignalQuery("cpu_steal_pct", "CPU steal", "%",
                '100 * avg by (host) (rate(node_cpu_seconds_total{job="node",mode="steal"}[5m]))',
                ("CloudCpuStealHigh",)),
    # Shop on EC2, one row per role.
    SignalQuery("http_rps", "HTTP req/s", "req/s",
                'sum by (role) (slo:http_requests:rate5m{host="cloud-workload"})', ("HttpTrafficAnomaly",)),
    SignalQuery("http_5xx_pct", "HTTP 5xx", "%",
                '100 * max by (role) (slo:http_error_ratio:rate5m{host="cloud-workload"})',
                ("ServiceSloFastBurn", "ServiceSloSlowBurn")),
    SignalQuery("http_p95_ms", "HTTP p95", "ms",
                '1000 * max by (role) (anomaly:http_latency_p95:rate5m{host="cloud-workload"})',
                ("HttpLatencyAnomaly",)),
    # z-scores behind the anomaly rules (z > 3 is a Đ parameter waiting for this data).
    SignalQuery("z_cpu", "z-score CPU", "z", "max by (host) (anomaly:node_cpu_usage:zscore)",
                ("CpuUsageAnomaly",), Z_BOUND, "phút |z|>3"),
    SignalQuery("z_http_rps", "z-score HTTP req/s", "z", "max by (role) (anomaly:http_requests:zscore)",
                ("HttpTrafficAnomaly",), Z_BOUND, "phút |z|>3"),
    SignalQuery("z_http_p95", "z-score HTTP p95", "z", "max by (role) (anomaly:http_latency_p95:zscore)",
                ("HttpLatencyAnomaly",), Z_BOUND, "phút |z|>3"),
    # Probe latency (public and tailscale) and ICMP.
    SignalQuery("probe_http_ms", "Probe HTTP", "ms",
                '1000 * max by (path, module) (probe_duration_seconds{job="http"})', ("ServiceHttpDown",)),
    SignalQuery("probe_icmp_ms", "Probe ICMP", "ms",
                '1000 * max by (host) (probe_duration_seconds{job="icmp"})', ("HostDown",)),
    # Short scrape gaps: minutes with at least one target down, per job (chooses for: of ExporterDown).
    SignalQuery("scrape_down", "Target up==0", "targets", "count by (job) (up == 0)",
                ("ExporterDown", "ServiceHttpDown"), 0.0, "phút có target down"),
    SignalQuery("pg_backends", "Kết nối shop_db", "conn",
                'sum(pg_stat_database_numbackends{datname="shop_db"})', ("WorkloadDatabaseDown",)),
    # GPU (gpu-sim / dcgm-exporter), one row per gpu.
    SignalQuery("gpu_temp_c", "GPU nhiệt độ", "°C", 'max by (gpu) (DCGM_FI_DEV_GPU_TEMP{job="gpu"})',
                ("GpuOverheat",)),
    SignalQuery("gpu_util_pct", "GPU util", "%", 'max by (gpu) (DCGM_FI_DEV_GPU_UTIL{job="gpu"})'),
    SignalQuery("gpu_power_w", "GPU công suất", "W", 'max by (gpu) (DCGM_FI_DEV_POWER_USAGE{job="gpu"})'),
)

Window = tuple[float, float]
Series = tuple[dict, list[tuple[float, float]]]


# -- time windows --------------------------------------------------------------------

def parse_iso(raw: str) -> float:
    return datetime.fromisoformat(raw.strip().replace("Z", "+00:00")).timestamp()


def parse_exclude(raw: str) -> Window:
    start, sep, end = raw.partition("/")
    if not sep:
        raise argparse.ArgumentTypeError(f"--exclude cần dạng START/END (ISO 8601): {raw!r}")
    s, e = parse_iso(start), parse_iso(end)
    if e <= s:
        raise argparse.ArgumentTypeError(f"--exclude END phải sau START: {raw!r}")
    return s, e


def excluded(ts: float, windows: list[Window]) -> bool:
    return any(s <= ts <= e for s, e in windows)


class WindowsError(Exception):
    """The Engine database could not be read for test_windows."""


ROOT = Path(__file__).resolve().parents[2]


def _env_value(env_file: Path, key: str) -> str:
    try:
        for line in Path(env_file).read_text(encoding="utf-8").splitlines():
            if line.strip().startswith(f"{key}="):
                return line.split("=", 1)[1].strip().strip('"').strip("'")
    except OSError:
        pass
    return ""


def load_test_windows(start_ts: float, end_ts: float, env_file: Path, run=None) -> list[Window]:
    """Trial windows overlapping [start, end] from the view test_window_ranges (E1)."""
    user, db = _env_value(env_file, "POSTGRES_USER"), _env_value(env_file, "POSTGRES_DB")
    if not user or not db:
        raise WindowsError(f"POSTGRES_USER/POSTGRES_DB thiếu trong {env_file}")
    sql = ("SELECT coalesce(json_agg(json_build_array(extract(epoch FROM lo), extract(epoch FROM hi))"
           " ORDER BY lo), '[]'::json) FROM test_window_ranges"
           f" WHERE hi >= to_timestamp({start_ts:.3f}) AND lo <= to_timestamp({end_ts:.3f})")
    cmd = ["sudo", "docker", "compose", "--env-file", str(env_file), "-f", "deploy/vm1-monitoring/compose.yaml",
           "exec", "-T", "postgres", "psql", "-U", user, "-d", db, "-v", "ON_ERROR_STOP=1", "-Atc", sql]
    run = run or (lambda c: subprocess.run(c, cwd=ROOT, capture_output=True, text=True,
                                          check=True, timeout=20).stdout)
    try:
        rows = json.loads(run(cmd).strip() or "[]")
        return [(float(lo), float(hi)) for lo, hi in rows]
    except (OSError, subprocess.SubprocessError, ValueError, TypeError) as exc:
        raise WindowsError(f"không đọc được test_windows: {type(exc).__name__}") from None


# -- rule thresholds (read from the rule files, L10) ---------------------------------

def load_rule_params(rules_dir: Path = RULES_DIR) -> dict[str, dict]:
    """alertname -> {"for": str, "expr": str} parsed from the rule YAML (no PyYAML needed)."""
    params: dict[str, dict] = {}
    for path in sorted(rules_dir.glob("*.yml")):
        text = path.read_text(encoding="utf-8")
        for block in re.split(r"^\s*- (?=alert:|record:)", text, flags=re.M)[1:]:
            m = re.match(r"alert:\s*(\S+)", block)
            if not m:
                continue
            for_m = re.search(r"^\s*for:\s*(\S+)", block, re.M)
            expr_m = re.search(r"^\s*expr:\s*(\|[-+]?\s*\n((?:\s{10,}.*\n?)+)|.+)", block, re.M)
            expr = ""
            if expr_m:
                expr = expr_m.group(2) if expr_m.group(2) else expr_m.group(1)
                expr = " ".join(expr.split())
            params[m.group(1)] = {"for": for_m.group(1) if for_m else "0s", "expr": expr}
    return params


# -- Prometheus ----------------------------------------------------------------------

def query_range(prom_url: str, expr: str, start_ts: float, end_ts: float, step_s: int = 60,
                urlopen=urllib.request.urlopen) -> list[Series]:
    params = urllib.parse.urlencode({"query": expr, "start": f"{start_ts:.0f}", "end": f"{end_ts:.0f}",
                                     "step": f"{step_s}s"})
    with urlopen(f"{prom_url.rstrip('/')}/api/v1/query_range?{params}", timeout=30) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    out: list[Series] = []
    for series in payload.get("data", {}).get("result", []):
        points = []
        for ts, raw in series.get("values", []):
            try:
                v = float(raw)
            except ValueError:
                continue
            if math.isfinite(v):
                points.append((float(ts), v))
        out.append((series.get("metric", {}), points))
    return out


# -- statistics ----------------------------------------------------------------------

def percentile(values: list[float], p: float) -> float:
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    rank = (len(ordered) - 1) * (p / 100.0)
    lo, hi = math.floor(rank), math.ceil(rank)
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (rank - lo)


@dataclass
class StatRow:
    signal_id: str
    title: str
    unit: str
    series: str
    samples: int
    min_val: float | None = None
    p50_val: float | None = None
    p95_val: float | None = None
    p99_val: float | None = None
    max_val: float | None = None
    mean_val: float | None = None
    stddev_val: float | None = None
    minutes_above: float | None = None


def series_name(labels: dict) -> str:
    keys = [k for k in sorted(labels) if k != "__name__"]
    return ",".join(f"{k}={labels[k]}" for k in keys) or "all"


def summarize(spec: SignalQuery, labels: dict, values: list[float], step_s: int) -> StatRow:
    row = StatRow(spec.signal_id, spec.title, spec.unit, series_name(labels), len(values))
    if not values:
        return row
    mean_v = sum(values) / len(values)
    row.min_val = round(min(values), 3)
    row.p50_val = round(percentile(values, 50), 3)
    row.p95_val = round(percentile(values, 95), 3)
    row.p99_val = round(percentile(values, 99), 3)
    row.max_val = round(max(values), 3)
    row.mean_val = round(mean_v, 3)
    row.stddev_val = round(math.sqrt(sum((x - mean_v) ** 2 for x in values) / len(values)), 3)
    if spec.count_above is not None:
        row.minutes_above = round(sum(1 for v in values if abs(v) > spec.count_above) * step_s / 60.0, 1)
    return row


@dataclass
class AlertEpisodes:
    alertname: str
    episodes: int
    total_minutes: float
    longest_minutes: float


def count_alert_episodes(series: list[Series], step_s: int, exclude: list[Window] | None = None) -> list[AlertEpisodes]:
    """One episode = a run of consecutive firing samples (gap <= step) of one label set."""
    exclude = exclude or []
    per_name: dict[str, list[float]] = {}
    for labels, points in series:
        name = labels.get("alertname", "unknown")
        stamps = sorted(ts for ts, _ in points if not excluded(ts, exclude))
        runs: list[float] = []
        prev = None
        for ts in stamps:
            if prev is not None and ts - prev <= step_s * 1.5:
                runs[-1] += step_s / 60.0
            else:
                runs.append(step_s / 60.0)
            prev = ts
        per_name.setdefault(name, []).extend(runs)
    return [AlertEpisodes(name, len(runs), round(sum(runs), 1), round(max(runs), 1))
            for name, runs in sorted(per_name.items()) if runs]


# -- output --------------------------------------------------------------------------

def _fmt(v) -> str:
    return "NA" if v is None else str(v)


def rule_cell(spec: SignalQuery, rules: dict[str, dict]) -> str:
    parts = []
    for name in spec.rules:
        r = rules.get(name)
        parts.append(f"`{name}` (for {r['for']}): `{r['expr'][:90]}`" if r else f"`{name}` (không thấy trong rules)")
    return "<br>".join(parts)


def render_markdown(rows: list[StatRow], episodes: list[AlertEpisodes], rules: dict[str, dict], *,
                    start_iso: str, end_iso: str, hours: float, exclude: list[Window]) -> str:
    by_id = {s.signal_id: s for s in SIGNALS}
    lines = [
        "# Báo cáo baseline (`N4.7`)",
        "",
        f"- **Cửa sổ đo:** `{start_iso}` → `{end_iso}` (`{hours:.1f}` giờ)",
        f"- **Khoảng loại trừ (thử nghiệm có chủ đích):** {len(exclude)}",
    ]
    if hours < 24:
        lines.append(f"- **Cảnh báo:** cửa sổ {hours:.1f} giờ < 24 giờ: chỉ dùng để chạy thử, chưa phải baseline.")
    lines += [
        "",
        "## Phân phối theo tín hiệu",
        "",
        "| Tín hiệu | Series | Đơn vị | Số mẫu | Min | p50 | p95 | p99 | Max | Mean ± Std | Đếm vượt | Rule (đọc từ file rule) |",
        "|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|",
    ]
    for r in rows:
        spec = by_id[r.signal_id]
        above = f"{_fmt(r.minutes_above)} {spec.count_label}" if spec.count_above is not None else ""
        mean = "NA" if r.mean_val is None else f"{r.mean_val} ± {r.stddev_val}"
        lines.append(f"| {r.title} | `{r.series}` | `{r.unit}` | {r.samples} | {_fmt(r.min_val)} | {_fmt(r.p50_val)} | "
                     f"{_fmt(r.p95_val)} | {_fmt(r.p99_val)} | {_fmt(r.max_val)} | {mean} | {above} | {rule_cell(spec, rules)} |")
    lines += ["", "## Cảnh báo trong cửa sổ (đếm theo đợt, trừ Watchdog)", ""]
    if episodes:
        lines += ["| alertname | Số đợt | Tổng phút | Đợt dài nhất (phút) |", "|---|---:|---:|---:|"]
        lines += [f"| {e.alertname} | {e.episodes} | {e.total_minutes} | {e.longest_minutes} |" for e in episodes]
    else:
        lines.append("Không có cảnh báo nào firing ngoài Watchdog.")
    lines.append("")
    return "\n".join(lines)


def write_raw_csv(columns: dict[str, dict[float, float]], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    names = sorted(columns)
    stamps = sorted({ts for col in columns.values() for ts in col})
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["timestamp_iso"] + names)
        for ts in stamps:
            iso = datetime.fromtimestamp(ts, tz=timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
            w.writerow([iso] + ["" if ts not in columns[n] else columns[n][ts] for n in names])


def collect(prom_url: str, start_ts: float, end_ts: float, step_s: int, exclude: list[Window],
            urlopen=urllib.request.urlopen) -> tuple[list[StatRow], dict[str, dict[float, float]], list[AlertEpisodes]]:
    rows: list[StatRow] = []
    columns: dict[str, dict[float, float]] = {}
    for spec in SIGNALS:
        try:
            result = query_range(prom_url, spec.promql, start_ts, end_ts, step_s, urlopen=urlopen)
        except Exception as exc:  # L8: an unreadable signal is reported as NA, with the reason
            print(f"[WARN] {spec.signal_id}: lỗi truy vấn ({type(exc).__name__}) → NA", file=sys.stderr)
            result = []
        if not result:
            rows.append(StatRow(spec.signal_id, spec.title, spec.unit, "all", 0))
            continue
        for labels, points in result:
            kept = [(ts, v) for ts, v in points if not excluded(ts, exclude)]
            rows.append(summarize(spec, labels, [v for _, v in kept], step_s))
            columns[f"{spec.signal_id}[{series_name(labels)}]"] = dict(kept)
    alerts = query_range(prom_url, 'ALERTS{alertstate="firing",alertname!="Watchdog"}', start_ts, end_ts, step_s,
                         urlopen=urlopen)
    return rows, columns, count_alert_episodes(alerts, step_s, exclude)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--prom-url", default="http://127.0.0.1:9090", help="Prometheus base URL on VM1")
    parser.add_argument("--hours", type=float, default=72.0, help="Window length in hours (baseline: 72; any value runs)")
    parser.add_argument("--step-seconds", type=int, default=60)
    parser.add_argument("--end-epoch", type=float, default=None, help="UTC epoch end (default: now)")
    parser.add_argument("--exclude", type=parse_exclude, action="append", default=[], metavar="START/END",
                        help="ISO 8601 window to drop (repeatable), e.g. 2026-12-12T01:00:00Z/2026-12-12T02:00:00Z")
    parser.add_argument("--env-file", type=Path, default=ROOT / ".env",
                        help="VM1 .env with POSTGRES_USER/POSTGRES_DB, to read test_windows")
    parser.add_argument("--no-db-windows", action="store_true",
                        help="do not read test_windows from the database (only --exclude)")
    parser.add_argument("--csv-out", type=Path, default=Path("evidence/baseline.csv"), help="raw series CSV")
    parser.add_argument("--md-out", type=Path, default=Path("evidence/baseline.md"))
    args = parser.parse_args(argv)

    if args.hours < 24:
        print(f"[WARN] --hours {args.hours} < 24: chạy thử, chưa phải baseline.", file=sys.stderr)
    end_ts = args.end_epoch if args.end_epoch is not None else time.time()
    start_ts = end_ts - args.hours * 3600.0
    iso = lambda t: datetime.fromtimestamp(t, tz=timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")

    exclude = list(args.exclude)
    if not args.no_db_windows:
        try:
            recorded = load_test_windows(start_ts, end_ts, args.env_file)
        except WindowsError as exc:
            print(f"[ERROR] {exc}. Chạy lại khi DB đọc được, hoặc thêm --no-db-windows và --exclude.",
                  file=sys.stderr)
            return 2
        print(f"[INFO] loại {len(recorded)} cửa sổ thử nghiệm từ test_windows.", file=sys.stderr)
        exclude += recorded
    args.exclude = exclude
    rows, columns, episodes = collect(args.prom_url, start_ts, end_ts, args.step_seconds, args.exclude)
    md = render_markdown(rows, episodes, load_rule_params(), start_iso=iso(start_ts), end_iso=iso(end_ts),
                         hours=args.hours, exclude=args.exclude)
    write_raw_csv(columns, args.csv_out)
    args.md_out.parent.mkdir(parents=True, exist_ok=True)
    args.md_out.write_text(md, encoding="utf-8")
    sys.stdout.write(md)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
