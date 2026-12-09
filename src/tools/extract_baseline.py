"""Extract 24–72h empirical baseline statistics from Prometheus TSDB for evidence/baseline.md.

Queries Prometheus `/api/v1/query_range` across the completed baseline window,
computes min / p50 / p95 / p99 / max / mean / stddev for each monitored signal,
verifies zero non-Watchdog alerts fired during the baseline window, and generates
data-driven threshold proposals without leaking private lab IP addresses.
"""

from __future__ import annotations

import argparse
import csv
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import statistics
import sys
import time
import urllib.parse
import urllib.request


@dataclass(frozen=True)
class SignalQuery:
    signal_id: str
    title: str
    unit: str
    promql: str
    related_rule: str
    current_threshold: str


SIGNALS: tuple[SignalQuery, ...] = (
    SignalQuery(
        "vm2_cpu_pct",
        "CPU workload-vm2 (On-Prem)",
        "%",
        '100 * max(node:cpu_usage_ratio:rate2m{host="workload-vm2"})',
        "HostHighCpu / CpuUsageAnomaly",
        "85% (for 3m) / z > 3 & +15%",
    ),
    SignalQuery(
        "ec2_cpu_pct",
        "CPU cloud-workload (AWS EC2)",
        "%",
        '100 * max(node:cpu_usage_ratio:rate2m{host="cloud-workload"})',
        "HostHighCpu / CpuUsageAnomaly",
        "85% (for 3m) / z > 3 & +15%",
    ),
    SignalQuery(
        "ec2_cpu_steal_pct",
        "CPU Steal cloud-workload (EC2 Hypervisor)",
        "%",
        '100 * avg(rate(node_cpu_seconds_total{job="node",host="cloud-workload",mode="steal"}[5m]))',
        "CloudCpuCreditsLow (tương quan)",
        "5% cảnh báo sớm / 10% bão hòa",
    ),
    SignalQuery(
        "vm2_ram_pct",
        "RAM workload-vm2 (On-Prem)",
        "%",
        '100 * max(node:memory_usage_ratio{host="workload-vm2"})',
        "HostHighMemory",
        "90% (for 5m)",
    ),
    SignalQuery(
        "ec2_ram_pct",
        "RAM cloud-workload (AWS EC2)",
        "%",
        '100 * max(node:memory_usage_ratio{host="cloud-workload"})',
        "HostHighMemory",
        "90% (for 5m)",
    ),
    SignalQuery(
        "vm2_disk_pct",
        "Disk đầy nhất workload-vm2",
        "%",
        '100 * max(node:filesystem_usage_ratio{host="workload-vm2"})',
        "FilesystemAlmostFull",
        "90% (for 2m)",
    ),
    SignalQuery(
        "vm2_http_rps",
        "Lưu lượng HTTP items-api (On-Prem, rate5m)",
        "req/s",
        'sum(slo:http_requests:rate5m{host="workload-vm2"})',
        "HttpTrafficAnomaly",
        "|z| > 3 & lệch > 50% nền 6h (for 10m)",
    ),
    SignalQuery(
        "cloud_http_rps",
        "Lưu lượng HTTP cloud-items-api (EC2, rate5m)",
        "req/s",
        'sum(slo:http_requests:rate5m{host="cloud-workload"})',
        "HttpTrafficAnomaly",
        "|z| > 3 & lệch > 50% nền 6h (for 10m)",
    ),
    SignalQuery(
        "vm2_http_5xx_pct",
        "Tỷ lệ lỗi HTTP 5xx items-api (On-Prem, 5m)",
        "%",
        '100 * max(slo:http_error_ratio:rate5m{host="workload-vm2"})',
        "ServiceSloFastBurn / SlowBurn",
        "1.44% (for 2m) / 0.6% (for 15m)",
    ),
    SignalQuery(
        "vm2_http_p95_ms",
        "Độ trễ xử lý p95 items-api (On-Prem, 5m)",
        "ms",
        '1000 * max(anomaly:http_latency_p95:rate5m{host="workload-vm2"})',
        "HttpLatencyAnomaly",
        "z > 3, > 1.5x nền 6h & +50 ms (for 10m)",
    ),
    SignalQuery(
        "vpn_icmp_rtt_ms",
        "RTT Hầm VPN Tailscale (VM1 -> EC2)",
        "ms",
        '1000 * max(probe_duration_seconds{job="icmp",host="cloud-workload"})',
        "VpnTunnelDown",
        "probe_success == 0 (for 1m)",
    ),
    SignalQuery(
        "cloud_https_readyz_ms",
        "Độ trễ HTTPS Công cộng Caddy (/readyz)",
        "ms",
        '1000 * max(probe_duration_seconds{job="http",host="cloud-workload",path="public",module="http_app"})',
        "ServiceHttpDown (path=public)",
        "probe_success == 0 (for 1m)",
    ),
)


@dataclass
class BaselineStatRow:
    signal_id: str
    title: str
    unit: str
    samples: int
    min_val: float
    p50_val: float
    p95_val: float
    p99_val: float
    max_val: float
    mean_val: float
    stddev_val: float
    related_rule: str
    current_threshold: str
    recommended_note: str


def percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    rank = (len(ordered) - 1) * (p / 100.0)
    lo = math.floor(rank)
    hi = math.ceil(rank)
    if lo == hi:
        return ordered[lo]
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (rank - lo)


def summarize_samples(spec: SignalQuery, values: list[float]) -> BaselineStatRow:
    if not values:
        return BaselineStatRow(
            signal_id=spec.signal_id,
            title=spec.title,
            unit=spec.unit,
            samples=0,
            min_val=0.0,
            p50_val=0.0,
            p95_val=0.0,
            p99_val=0.0,
            max_val=0.0,
            mean_val=0.0,
            stddev_val=0.0,
            related_rule=spec.related_rule,
            current_threshold=spec.current_threshold,
            recommended_note="Chưa có mẫu trong cửa sổ truy vấn",
        )
    mean_v = sum(values) / len(values)
    std_v = math.sqrt(sum((x - mean_v) ** 2 for x in values) / len(values))
    p99_v = percentile(values, 99.0)
    max_v = max(values)

    if spec.unit == "%" and "5xx" not in spec.signal_id and "steal" not in spec.signal_id:
        safe_floor = round(max(p99_v + 15.0, mean_v + 4.0 * max(std_v, 1.0)), 1)
        rec = f"Giữ ngưỡng tĩnh >= {min(95.0, max(safe_floor, 80.0)):.0f}% (cao hơn p99 baseline {p99_v:.1f}%)"
    elif "p95_ms" in spec.signal_id:
        rec = f"p99 nền = {p99_v:.1f} ms; giữ rào cộng thêm +50 ms để tránh báo giả"
    elif "rps" in spec.signal_id:
        rec = f"Biên độ ngày/đêm [{min(values):.2f}, {max_v:.2f}] req/s; stddev = {std_v:.3f}"
    else:
        rec = f"Ổn định quanh p50 = {statistics.median(values):.2f} {spec.unit} (max = {max_v:.2f})"

    return BaselineStatRow(
        signal_id=spec.signal_id,
        title=spec.title,
        unit=spec.unit,
        samples=len(values),
        min_val=round(min(values), 3),
        p50_val=round(percentile(values, 50.0), 3),
        p95_val=round(percentile(values, 95.0), 3),
        p99_val=round(p99_v, 3),
        max_val=round(max_v, 3),
        mean_val=round(mean_v, 3),
        stddev_val=round(std_v, 3),
        related_rule=spec.related_rule,
        current_threshold=spec.current_threshold,
        recommended_note=rec,
    )


def query_range_values(
    prom_url: str,
    expr: str,
    start_ts: float,
    end_ts: float,
    step_s: int = 60,
    urlopen=urllib.request.urlopen,
) -> list[float]:
    params = urllib.parse.urlencode(
        {
            "query": expr,
            "start": f"{start_ts:.0f}",
            "end": f"{end_ts:.0f}",
            "step": f"{step_s}s",
        }
    )
    url = f"{prom_url.rstrip('/')}/api/v1/query_range?{params}"
    with urlopen(url, timeout=20) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    results = payload.get("data", {}).get("result", [])
    vals: list[float] = []
    for series in results:
        for _, raw_v in series.get("values", []):
            try:
                num = float(raw_v)
                if math.isfinite(num):
                    vals.append(num)
            except ValueError:
                pass
    return vals


def count_false_alerts_in_window(
    prom_url: str,
    start_ts: float,
    end_ts: float,
    step_s: int = 60,
    urlopen=urllib.request.urlopen,
) -> tuple[int, list[str]]:
    params = urllib.parse.urlencode(
        {
            "query": 'ALERTS{alertstate="firing",alertname!="Watchdog"}',
            "start": f"{start_ts:.0f}",
            "end": f"{end_ts:.0f}",
            "step": f"{step_s}s",
        }
    )
    url = f"{prom_url.rstrip('/')}/api/v1/query_range?{params}"
    with urlopen(url, timeout=20) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    results = payload.get("data", {}).get("result", [])
    names = sorted({s.get("metric", {}).get("alertname", "unknown") for s in results})
    total_samples = sum(len(s.get("values", [])) for s in results)
    return total_samples, names


def render_baseline_markdown(
    rows: list[BaselineStatRow],
    *,
    start_iso: str,
    end_iso: str,
    hours: float,
    false_alert_samples: int,
    false_alert_names: list[str],
) -> str:
    verdict = (
        "ĐẠT — 0 cảnh báo nào nổ trong suốt cửa sổ baseline."
        if false_alert_samples == 0
        else f"CẦN HIỆU CHỈNH — xuất hiện {false_alert_samples} mẫu firing ({', '.join(false_alert_names)})."
    )
    lines = [
        "# Báo cáo Đo Baseline 24–72 Giờ & Hiệu chỉnh Ngưỡng Cảnh báo (`N4.7`)",
        "",
        f"- **Cửa sổ đo:** `{start_iso}` → `{end_iso}` (`{hours:.1f}` giờ, bước lấy mẫu tổng hợp `60s`)",
        "- **Chế độ tải nền:** `traffic-gen` chạy `TRAFFIC_PATTERN=diurnal` (chu kỳ ngày/đêm + nhiễu Poisson + đột biến ngắn 75s/giờ, không tiêm lỗi).",
        f"- **Kiểm chứng không báo giả trong cửa sổ baseline:** **{verdict}**",
        "",
        "## Bảng Phân phối Thực nghiệm & Đối chiếu Ngưỡng",
        "",
        "| Tín hiệu | Đơn vị | Số mẫu | Min | p50 | p95 | p99 | Max | Mean ± Std | Rule liên quan | Ngưỡng hiện tại | Nhận xét hiệu chỉnh |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---|---|---|",
    ]
    for r in rows:
        lines.append(
            f"| {r.title} | `{r.unit}` | {r.samples} | {r.min_val} | {r.p50_val} | "
            f"{r.p95_val} | {r.p99_val} | {r.max_val} | {r.mean_val} ± {r.stddev_val} | "
            f"`{r.related_rule}` | {r.current_threshold} | {r.recommended_note} |"
        )
    lines.append("")
    return "\n".join(lines)


def write_csv(rows: list[BaselineStatRow], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = list(BaselineStatRow.__dataclass_fields__.keys())
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        for r in rows:
            writer.writerow(asdict(r))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prom-url", default="http://127.0.0.1:9090", help="Prometheus base URL on VM1")
    parser.add_argument("--hours", type=float, default=48.0, help="Baseline window length in hours (24..72)")
    parser.add_argument("--step-seconds", type=int, default=60, help="Query range resolution in seconds (default: 60)")
    parser.add_argument("--end-epoch", type=float, default=None, help="Optional UTC epoch end timestamp (default: now)")
    parser.add_argument("--csv-out", type=Path, default=Path("evidence/baseline.csv"))
    parser.add_argument("--md-out", type=Path, default=Path("evidence/baseline.md"))
    args = parser.parse_args()

    end_ts = args.end_epoch if args.end_epoch is not None else time.time()
    start_ts = end_ts - (args.hours * 3600.0)
    start_iso = datetime.fromtimestamp(start_ts, tz=timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
    end_iso = datetime.fromtimestamp(end_ts, tz=timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")

    rows: list[BaselineStatRow] = []
    for sig in SIGNALS:
        vals = query_range_values(args.prom_url, sig.promql, start_ts, end_ts, step_s=args.step_seconds)
        rows.append(summarize_samples(sig, vals))

    false_samples, false_names = count_false_alerts_in_window(
        args.prom_url, start_ts, end_ts, step_s=args.step_seconds
    )
    md = render_baseline_markdown(
        rows,
        start_iso=start_iso,
        end_iso=end_iso,
        hours=args.hours,
        false_alert_samples=false_samples,
        false_alert_names=false_names,
    )

    if args.csv_out is not None:
        write_csv(rows, args.csv_out)
    if args.md_out is not None:
        args.md_out.parent.mkdir(parents=True, exist_ok=True)
        args.md_out.write_text(md, encoding="utf-8")
    sys.stdout.write(md)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
