#!/usr/bin/env python3
"""L26 · RQ2: how much does the Engine cut alert noise compared with a WELL CONFIGURED
Alertmanager, on the same alerts?

The alerts of each benchmark trial are already recorded in the Engine history
(`episodes`, one row per Prometheus alert with its labels, start and end). This tool
replays them, offline, through three configurations:

  A. raw Alertmanager      group_by ['...'], no inhibition: one message per alert
  B. complete Alertmanager deploy/vm1-monitoring/alertmanager/baseline/alertmanager-baseline.yml
                           (group_by host, group_wait, group_interval, inhibit_rules)
  C. Moni Engine           the cards it really sent (notification_log) and their roots

B is simulated with Alertmanager's documented semantics: anchored regex matchers, a label
that is absent equals "", inhibition only while the source alert fires and only when the
`equal` labels match, one notification per group at group_wait, then at most one per
group_interval and only when the set of firing alerts changed, and one "resolved" message
when the group empties. It is a model, not Alertmanager itself; the model is unit tested.

Usage (on VM1, after a benchmark):
  sudo python3 src/tools/eval_rq2.py --run-id bench-20261213T052... --env-file .env \\
      --md-out ~/rq2.md --json-out ~/rq2-episodes.json
  python3 src/tools/eval_rq2.py --from-json ~/rq2-episodes.json      # re-run offline
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
from eval_benchmark import _iso_for_py310  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
BASELINE_FILE = ROOT / "deploy/vm1-monitoring/alertmanager/baseline/alertmanager-baseline.yml"
WINDOW_BEFORE_S = 30.0     # same bounds as the view test_window_ranges
WINDOW_AFTER_S = 900.0

# What each benchmark scenario really breaks: the alert that carries the cause, and the
# DOWN alerts that are true. Any other DOWN alert a person receives is a false "it is down".
SCENARIO_TRUTH = {
    "host_high_cpu": ({"HostHighCpu"}, set()),
    "cpu_usage_anomaly": ({"CpuUsageAnomaly"}, set()),
    "disk_almost_full": ({"FilesystemAlmostFull"}, set()),
    "db_outage": ({"WorkloadDatabaseDown"}, {"WorkloadDatabaseDown", "ContainerDown"}),
    "caddy_down": ({"ServiceHttpDown"}, {"ServiceHttpDown"}),
    "gpu_lost": ({"GpuLost"}, {"GpuLost"}),
    "vpn_tunnel_cut": ({"VpnTunnelDown"}, {"VpnTunnelDown"}),
}


@dataclass
class Alert:
    name: str
    labels: dict
    start: float
    end: float

    def active(self, t: float) -> bool:
        return self.start <= t < self.end


@dataclass
class InhibitRule:
    source: list
    target: list
    equal: list


@dataclass
class Config:
    group_by: list
    group_wait: float
    group_interval: float
    inhibit: list


@dataclass
class ArmResult:
    messages: int = 0                     # messages announcing firing alerts
    resolved_messages: int = 0
    first_message: list = field(default_factory=list)
    notified: list = field(default_factory=list)   # alerts a person was told about
    sent: list = field(default_factory=list)       # (second, [firing alertnames]) per firing message

    def false_down(self, expected_down: set) -> int:
        return sum(1 for a in self.notified
                   if a.labels.get("moni_state") == "down" and a.name not in expected_down)


# -- Alertmanager semantics --------------------------------------------------------------

_MATCHER = re.compile(r'^\s*([A-Za-z_][A-Za-z0-9_]*)\s*(=~|!~|!=|=)\s*"(.*)"\s*$')


def matches(matchers: list, labels: dict) -> bool:
    for m in matchers:
        found = _MATCHER.match(m)
        if not found:
            raise ValueError(f"matcher không hiểu được: {m!r}")
        name, op, value = found.groups()
        have = str(labels.get(name, ""))
        if op == "=" and have != value:
            return False
        if op == "!=" and have == value:
            return False
        if op == "=~" and not re.fullmatch(value, have):
            return False
        if op == "!~" and re.fullmatch(value, have):
            return False
    return True


def inhibited(target: Alert, t: float, alerts: list, rules: list) -> bool:
    for rule in rules:
        if not matches(rule.target, target.labels):
            continue
        for src in alerts:
            if src is target or not src.active(t) or not matches(rule.source, src.labels):
                continue
            if all(str(src.labels.get(k, "")) == str(target.labels.get(k, "")) for k in rule.equal):
                return True
    return False


def _seconds(value) -> float:
    m = re.fullmatch(r"(\d+)(ms|s|m|h)", str(value))
    if not m:
        raise ValueError(f"thời lượng không hiểu được: {value!r}")
    n, unit = int(m.group(1)), m.group(2)
    return n * {"ms": 0.001, "s": 1, "m": 60, "h": 3600}[unit]


def load_config(path: Path) -> Config:
    doc = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    route = doc["route"]
    rules = [InhibitRule(r.get("source_matchers", []), r.get("target_matchers", []), r.get("equal", []))
             for r in doc.get("inhibit_rules", [])]
    return Config(route.get("group_by", ["..."]), _seconds(route.get("group_wait", "30s")),
                  _seconds(route.get("group_interval", "5m")), rules)


def simulate_raw(alerts: list) -> ArmResult:
    """A: group_by ['...'], no inhibition: every alert is its own message."""
    ordered = sorted((a for a in alerts if a.name != "Watchdog"), key=lambda a: a.start)
    return ArmResult(messages=len(ordered), resolved_messages=len(ordered),
                     first_message=[ordered[0].name] if ordered else [], notified=ordered)


def simulate_alertmanager(alerts: list, cfg: Config, step: float = 1.0) -> ArmResult:
    """B: group_by + group_wait + group_interval + inhibit_rules."""
    alerts = [a for a in alerts if a.name != "Watchdog"]
    res = ArmResult()
    if not alerts:
        return res
    groups = defaultdict(list)
    for a in alerts:
        groups[tuple(str(a.labels.get(k, "")) for k in cfg.group_by)].append(a)
    first_sent_at = None
    told = []
    for members in groups.values():
        t = min(a.start for a in members)
        end = max(a.end for a in members) + cfg.group_wait + 2 * cfg.group_interval
        next_flush = None
        last_sent: frozenset = frozenset()
        while t <= end:
            visible = frozenset(id(a) for a in members if a.active(t) and not inhibited(a, t, alerts, cfg.inhibit))
            if next_flush is None and visible:
                next_flush = t + cfg.group_wait
            if next_flush is not None and t >= next_flush:
                if visible != last_sent:
                    if visible:
                        res.messages += 1
                        names = sorted(a.name for a in members if id(a) in visible)
                        res.sent.append((t, names))
                        if first_sent_at is None or t < first_sent_at:
                            first_sent_at, res.first_message = t, names
                        told.extend(a for a in members if id(a) in visible and a not in told)
                    else:
                        res.resolved_messages += 1
                    last_sent = visible
                next_flush = None if not visible else next_flush + cfg.group_interval
                if not visible:
                    last_sent = frozenset()
            t += step
    res.notified = told
    res.sent.sort(key=lambda x: x[0])
    return res


def arm_from_sink(lines: list, lo: float, hi: float, arm: str = "B1") -> ArmResult:
    """B measured (L28/L30): what one shadow Alertmanager really sent in [lo, hi].
    Lines written before L30 carry no `arm` and came from B1."""
    res = ArmResult()
    told_keys = set()
    for line in sorted(lines, key=lambda x: x["received_at"]):
        at = float(line["received_at"])
        if not lo <= at <= hi or line.get("arm", "B1") != arm:
            continue
        body = line.get("body") or {}
        firing = [a for a in body.get("alerts", []) if a.get("status") == "firing"]
        if body.get("status") == "firing" and firing:
            res.messages += 1
            res.sent.append((at, sorted(a["labels"].get("alertname", "") for a in firing)))
            if not res.first_message:
                res.first_message = sorted(a["labels"].get("alertname", "") for a in firing)
            for a in firing:
                labels = dict(a.get("labels", {}))
                key = tuple(sorted(labels.items()))
                if key not in told_keys:
                    told_keys.add(key)
                    res.notified.append(Alert(labels.get("alertname", ""), labels, at, at))
        elif body.get("status") == "resolved":
            res.resolved_messages += 1
    return res


# -- trials -------------------------------------------------------------------------------

def window_spans(windows: list) -> dict:
    """Each trial owns [start - 30 s, min(end + 900 s, next start - 30 s)]."""
    ordered = sorted(windows, key=lambda w: w["started_at"])
    spans = {}
    for i, w in enumerate(ordered):
        lo = w["started_at"] - WINDOW_BEFORE_S
        hi = (w["ended_at"] if w["ended_at"] is not None else w["started_at"]) + WINDOW_AFTER_S
        if i + 1 < len(ordered):
            hi = min(hi, ordered[i + 1]["started_at"] - WINDOW_BEFORE_S)
        spans[w["id"]] = (lo, hi)
    return spans


def _epoch(value) -> float | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    # Postgres trims fraction zeros ('.74'); VM1 runs Python 3.10, which cannot read that.
    return datetime.fromisoformat(_iso_for_py310(str(value))).timestamp()


def load_live(run_ids: list, env_file: Path) -> dict:
    sys.path.insert(0, str(ROOT / "src/tools"))
    from eval_benchmark import LiveDb  # noqa: E402  (same Postgres access as the benchmark)
    db = LiveDb(env_file)
    ids = ",".join("'" + r.replace("'", "''") + "'" for r in run_ids)
    windows = db._json(
        "SELECT coalesce(json_agg(json_build_object('id', id, 'run_id', run_id, 'scenario', scenario,"
        " 'trial', trial, 'started_at', started_at, 'ended_at', ended_at) ORDER BY started_at), '[]'::json)"
        f" FROM test_windows WHERE run_id IN ({ids})") or []
    if not windows:
        raise SystemExit(f"Không có test_windows nào cho run_id {run_ids}")
    lo = min(_epoch(w["started_at"]) for w in windows) - WINDOW_BEFORE_S
    hi = max(_epoch(w["ended_at"] or w["started_at"]) for w in windows) + WINDOW_AFTER_S
    span = f"to_timestamp({lo}) AND to_timestamp({hi})"
    episodes = db._json(
        "SELECT coalesce(json_agg(json_build_object('alertname', alertname, 'labels', labels_json,"
        " 'start', first_received_at, 'end', coalesce(ends_at, last_received_at)) ORDER BY first_received_at), '[]'::json)"
        f" FROM episodes WHERE alertname <> 'Watchdog' AND first_received_at BETWEEN {span}") or []
    cards = db._json(
        "SELECT coalesce(json_agg(json_build_object('action', n.action, 'sent_at', n.sent_at,"
        " 'root', i.root_cause, 'card_root', n.root_cause, 'kind', n.kind, 'ring', n.ring)"
        " ORDER BY n.sent_at), '[]'::json)"
        " FROM notification_log n LEFT JOIN incidents i ON i.id = n.incident_id"
        f" WHERE n.ok AND n.sent_at BETWEEN {span}") or []
    return {"windows": windows, "episodes": episodes, "cards": cards, "sink": load_sink(env_file)}


def load_sink(env_file: Path, run=None) -> list | None:
    """Lines am-sink wrote (L28); None when the shadow Alertmanager is not deployed."""
    import subprocess
    cmd = ["sudo", "docker", "compose", "--env-file", str(env_file), "-f", "deploy/vm1-monitoring/compose.yaml",
           "exec", "-T", "am-sink", "sh", "-c", "cat /data/am-baseline.jsonl 2>/dev/null || true"]
    run = run or (lambda c: subprocess.run(c, cwd=ROOT, capture_output=True, text=True, timeout=60, check=True).stdout)
    try:
        out = run(cmd)
    except (OSError, subprocess.SubprocessError) as exc:
        sys.stderr.write(f"[WARN] không đọc được am-sink ({type(exc).__name__}): bảng chỉ có B mô phỏng\n")
        return None
    return [json.loads(x) for x in out.splitlines() if x.strip()]


def evaluate(data: dict, cfg: Config) -> list:
    sys.path.insert(0, str(ROOT / "src/tools"))
    from eval_benchmark import SCENARIOS  # noqa: E402
    windows = [dict(w, started_at=_epoch(w["started_at"]), ended_at=_epoch(w["ended_at"])) for w in data["windows"]]
    spans = window_spans(windows)
    episodes = [Alert(e["alertname"], dict(e["labels"], alertname=e["alertname"]), _epoch(e["start"]),
                      _epoch(e["end"]) or _epoch(e["start"]) + 60) for e in data["episodes"]]
    cards = [dict(c, sent_at=_epoch(c["sent_at"])) for c in data["cards"]]
    rows = []
    for w in windows:
        lo, hi = spans[w["id"]]
        mine = [a for a in episodes if lo <= a.start <= hi]
        root_alerts, true_down = SCENARIO_TRUTH.get(w["scenario"], (set(), set()))
        a = simulate_raw(mine)
        b = simulate_alertmanager(mine, cfg)
        mine_cards = [c for c in cards if lo <= c["sent_at"] <= hi]
        # L31: rows written before the E0 ledger have no kind; their sends count as cards.
        sent = [c for c in mine_cards if c["action"] == "send" and c.get("kind") in (None, "card")]
        edits = [c for c in mine_cards if c["action"] == "edit"]
        ledger = all(c.get("kind") is not None for c in mine_cards) and bool(mine_cards)
        expected = set(SCENARIOS[w["scenario"]].expected_roots) if w["scenario"] in SCENARIOS else set()
        rows.append({
            "scenario": w["scenario"], "trial": w["trial"], "alerts": len(mine),
            "A_msgs": a.messages, "B_msgs": b.messages, "C_cards": len(sent), "C_edits": len(edits),
            "A_first_has_root": int(bool(set(a.first_message) & root_alerts)),
            "B_first_has_root": int(bool(set(b.first_message) & root_alerts)),
            "C_root_correct": int(bool(sent) and {c["root"] for c in sent} == expected),
            **first_card_scores(mine_cards, sent, expected, ledger),
            "A_false_down": a.false_down(true_down), "B_false_down": b.false_down(true_down),
            "B_first_message": " ".join(b.first_message),
        })
        sink = data.get("sink")
        for arm, key in (("B1", "Breal"), ("B2", "B2real")):
            if sink is None:
                rows[-1].update({f"{key}_msgs": "", f"{key}_first_has_root": "", f"{key}_false_down": ""})
                continue
            br = arm_from_sink(sink, lo, hi, arm)
            rows[-1].update({f"{key}_msgs": br.messages,
                             f"{key}_first_has_root": int(bool(set(br.first_message) & root_alerts)),
                             f"{key}_false_down": br.false_down(true_down)})
    return rows


def first_card_scores(mine_cards: list, sent: list, expected: set, ledger: bool) -> dict:
    """L31 · E0: was the root on the FIRST card right, how long until a card showed the right
    root, and how many times the phone rang. Empty strings: rows from before the ledger."""
    if not ledger or not sent:
        return {"C_first_root_ok": "", "C_right_root_after_s": "", "C_rings": ""}
    first = min(sent, key=lambda c: c["sent_at"])
    right = [c["sent_at"] for c in mine_cards if c.get("card_root") in expected]
    return {
        "C_first_root_ok": int(first.get("card_root") in expected),
        "C_right_root_after_s": round(min(right) - first["sent_at"], 3) if right else "",
        "C_rings": sum(1 for c in mine_cards if c.get("ring")),
    }


def render(rows: list) -> str:
    by = defaultdict(list)
    for r in rows:
        by[r["scenario"]].append(r)
    mean = lambda xs: round(sum(xs) / len(xs), 2) if xs else ""  # noqa: E731
    pct = lambda xs: f"{round(100 * sum(xs) / len(xs))}%" if xs else ""  # noqa: E731
    lines = [
        "| Kịch bản | N | Cảnh báo (TB) | A thô: tin | B Alertmanager hoàn chỉnh: tin | C Engine: thẻ (+ sửa) "
        "| Tin đầu có gốc A / B / C | Báo DOWN sai A / B |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for name, g in by.items():
        lines.append(
            f"| {name} | {len(g)} | {mean([r['alerts'] for r in g])} | {mean([r['A_msgs'] for r in g])} "
            f"| {mean([r['B_msgs'] for r in g])} | {mean([r['C_cards'] for r in g])} (+{mean([r['C_edits'] for r in g])}) "
            f"| {pct([r['A_first_has_root'] for r in g])} / {pct([r['B_first_has_root'] for r in g])} / "
            f"{pct([r['C_root_correct'] for r in g])} "
            f"| {sum(r['A_false_down'] for r in g)} / {sum(r['B_false_down'] for r in g)} |")
    real = [r for r in rows if r.get("Breal_msgs") != ""]
    if real:
        lines += ["", "B thật (L28, Alertmanager đối chứng chạy song song) so với B mô phỏng:", "",
                  "| Kịch bản | N | B thật: tin | B mô phỏng: tin | Tin đầu có gốc: thật / mô phỏng "
                  "| Báo DOWN sai: thật / mô phỏng |", "|---|---|---|---|---|---|"]
        byr = defaultdict(list)
        for r in real:
            byr[r["scenario"]].append(r)
        for name, g in byr.items():
            lines.append(
                f"| {name} | {len(g)} | {mean([r['Breal_msgs'] for r in g])} | {mean([r['B_msgs'] for r in g])} "
                f"| {pct([r['Breal_first_has_root'] for r in g])} / {pct([r['B_first_has_root'] for r in g])} "
                f"| {sum(r['Breal_false_down'] for r in g)} / {sum(r['B_false_down'] for r in g)} |")
    lines.append("")
    lines.append("Số tin là trung bình mỗi lần thử (chỉ tin báo đang lỗi, không tính tin \"đã hết\"). "
                 "C: \"Tin đầu có gốc\" là thẻ chỉ đúng gốc. B là mô hình Alertmanager, xem docstring eval_rq2.py.")
    return "\n".join(lines) + "\n"


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    src = p.add_mutually_exclusive_group(required=True)
    src.add_argument("--run-id", help="run_id của benchmark (nhiều run cách nhau bằng dấu phẩy)")
    src.add_argument("--from-json", type=Path, help="đọc dữ liệu đã xuất bằng --json-out")
    p.add_argument("--env-file", type=Path, default=ROOT / ".env")
    p.add_argument("--baseline", type=Path, default=BASELINE_FILE)
    p.add_argument("--json-out", type=Path)
    p.add_argument("--md-out", type=Path)
    args = p.parse_args()
    if args.from_json:
        data = json.loads(args.from_json.read_text(encoding="utf-8"))
    else:
        data = load_live([r.strip() for r in args.run_id.split(",") if r.strip()], args.env_file)
    if args.json_out:
        args.json_out.write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
    table = render(evaluate(data, load_config(args.baseline)))
    if args.md_out:
        args.md_out.write_text(table, encoding="utf-8")
    sys.stdout.write(table)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
