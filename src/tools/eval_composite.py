#!/usr/bin/env python3
"""Composite (multi-fault) benchmark for Engine v2 (L37, docs/rq2-protocol.md §6).

Each composite scenario is a list of steps. A step starts one demo.sh fault either at a
fixed offset from the composite start, or ``after_firing``: N seconds after a named alert
fires in Prometheus. Once every step's detection alert has fired, the faults are held
HOLD_S more seconds (so late signals, precursors and aftershocks get a chance), then
stopped in reverse order; then the runner waits until every incident of the trial is
closed.

Scored per fault (not per trial), from the Engine's ledger (notification_log, E0):
* detected / detect_s: its alert fired, seconds after its own step started;
* card_s: first ringing message of the incident whose final root is the fault's root,
  seconds after its own step started (W1: a second fault on the same host must not wait);
* first_root_ok: that first ringing message already named the right root.
Per trial: the set of final roots equals the expected set; rings (Engine messages that
ring the phone); precursor_ok when the scenario expects (or forbids) a precursor line.

Alertmanager B1/B2 are scored by eval_rq2 from am-sink over the same test_windows.

    python3 src/tools/eval_composite.py --list
    python3 src/tools/eval_composite.py --dry-run -s w1_db_then_gpu
    sudo -s; python3 src/tools/eval_composite.py -s all -n 3 --vm2-ssh vm2 --ec2-ssh ec2 \\
        --prom-url http://<IP Tailscale VM1>:9090 --out evidence/composite.csv
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
import time
from dataclasses import dataclass
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import eval_benchmark as bench  # noqa: E402

HOLD_S = 60.0
MAX_HOLD_S = 600.0   # past this, chaos guards (vpn-cut 180 s, vm2-net-cut 240 s, ...) end faults on their own
DETECT_TIMEOUT_S = 600.0
POLL_S = 15.0
PRECURSOR_PREFIX = "Dấu hiệu từ trước: "


@dataclass(frozen=True)
class Step:
    scenario: str            # demo.sh scenario name
    detect: str              # alert that marks this fault detected
    root: str                # root the Engine should give this fault
    at_s: float = 0.0        # offset: from the composite start, or from `after` firing
    after: str | None = None  # after_firing(<alert>, +at_s)


@dataclass(frozen=True)
class Composite:
    name: str
    group: str
    steps: tuple
    description: str
    precursor: tuple | None = None   # (root whose card must show it, "Alert@node")
    no_precursor_on: tuple = ()      # roots whose card must not show any precursor
    expect: tuple | None = None      # final roots when they are not the steps' roots (L50)

    @property
    def expected_roots(self) -> tuple:
        if self.expect is not None:
            return tuple(sorted(self.expect))
        return tuple(sorted({s.root for s in self.steps}))


COMPOSITES = {c.name: c for c in (
    Composite("w1_db_then_gpu", "W1", (
        Step("db-down", "WorkloadDatabaseDown", "workload-db"),
        Step("gpu-lost", "GpuLost", "gpu-0", at_s=40)),
        "Hai lỗi độc lập trên VM2 cách 40 s: 2 thẻ, thẻ thứ hai không chờ group_interval"),
    Composite("w1_db_then_disk", "W1", (
        Step("db-down", "WorkloadDatabaseDown", "workload-db"),
        Step("disk-full", "FilesystemAlmostFull", "anomaly:workload-vm2", at_s=40)),
        "DB chết rồi đĩa đầy trên cùng VM2"),
    Composite("w2_ping_block_db", "W2", (
        Step("icmp-drop", "HostDown", "anomaly:workload-vm2"),
        Step("db-down", "WorkloadDatabaseDown", "workload-db", at_s=10)),
        "VM2 chỉ mất ping (mất quan sát) + DB chết thật: không được che DB"),
    # Caddy first: demo.sh reaches EC2 over SSH through the tunnel that vpn-cut breaks.
    Composite("w2_vpn_and_caddy", "W2", (
        Step("caddy-down", "ServiceHttpDown", "cloud-ingress"),
        Step("vpn-cut", "VpnTunnelDown", "vpn-tunnel", at_s=10)),
        "Caddy chết rồi cắt VPN: B1 che Caddy bắc cầu (W2), Engine giữ 2 gốc"),
    Composite("w3_gpu_overheat_then_lost", "W3", (
        Step("gpu-overheat", "GpuOverheat", "anomaly:gpu-0"),
        Step("gpu-lost", "GpuLost", "gpu-0", at_s=30, after="GpuOverheat")),
        "GPU nóng rồi rớt bus: thẻ gpu-0 có dòng dấu hiệu từ trước",
        precursor=("gpu-0", "GpuOverheat@gpu-0")),
    Composite("w3_mem_then_db", "W3", (
        Step("mem-high", "HostHighMemory", "anomaly:workload-vm2"),
        Step("db-down", "WorkloadDatabaseDown", "workload-db", at_s=30, after="HostHighMemory")),
        "RAM VM2 cao rồi DB chết: dấu hiệu từ trước, không nói là nguyên nhân",
        precursor=("workload-db", "HostHighMemory@workload-vm2")),
    Composite("w3_trap_loss_db", "W3", (
        Step("net-loss", "HostNetworkDegraded", "anomaly:workload-vm2"),
        Step("db-down", "WorkloadDatabaseDown", "workload-db")),
        "Bẫy: mất gói và DB chết cùng lúc; cảnh báo mất gói bắn sau nên không phải dấu hiệu từ trước",
        no_precursor_on=("workload-db",)),
    Composite("e4_vm2_cut_and_caddy", "E4", (
        Step("vm2-net-cut", "HostDown", "workload-vm2"),
        Step("caddy-down", "ServiceHttpDown", "cloud-ingress", at_s=10)),
        "VM2 mất mạng (chỉ tín hiệu mất dấu) + Caddy chết: 2 gốc"),
    # L50: the case E4 is for. Ping blocked first: a lost-observation card on VM2. Then VM2
    # really cut off: that same card must become the outage (one card, one more ring when it
    # escalates), not a second card beside a lost-observation card that still says "alive".
    Composite("e4_ping_then_cut", "E4", (
        Step("icmp-drop", "HostDown", "anomaly:workload-vm2"),
        Step("vm2-net-cut", "ExporterDown", "workload-vm2", at_s=30, after="HostDown")),
        "Chặn ping VM2 rồi cắt mạng thật: thẻ mất quan sát thành thẻ sự cố, không ra thẻ thứ hai",
        expect=("workload-vm2",)),
    # L49: the five single faults of the 13/12 run, as a control with the same hold and scoring.
    Composite("single_db", "single", (Step("db-down", "WorkloadDatabaseDown", "workload-db"),),
              "Đối chứng: chỉ db chết"),
    Composite("single_caddy", "single", (Step("caddy-down", "ServiceHttpDown", "cloud-ingress"),),
              "Đối chứng: chỉ Caddy chết"),
    Composite("single_gpu_lost", "single", (Step("gpu-lost", "GpuLost", "gpu-0"),),
              "Đối chứng: chỉ mất GPU"),
    Composite("single_disk", "single", (Step("disk-full", "FilesystemAlmostFull", "anomaly:workload-vm2"),),
              "Đối chứng: chỉ đĩa đầy"),
    Composite("single_vpn", "single", (Step("vpn-cut", "VpnTunnelDown", "vpn-tunnel"),),
              "Đối chứng: chỉ cắt VPN"),
    Composite("storm_four_faults", "storm", (
        Step("gpu-lost", "GpuLost", "gpu-0"),
        Step("db-down", "WorkloadDatabaseDown", "workload-db", at_s=20),
        Step("caddy-down", "ServiceHttpDown", "cloud-ingress", at_s=45),
        Step("disk-full", "FilesystemAlmostFull", "anomaly:workload-vm2", at_s=70)),
        "Bão: 4 lỗi lệch 20–25 s, 4 gốc, 4 thẻ"),
)}


class CompositeDb(bench.LiveDb):
    def alert_started(self, alertname: str, since: float):
        """When Prometheus started firing the first episode of an alert since a moment (L46)."""
        name = alertname.replace("'", "''")
        got = self._json(
            "SELECT coalesce(json_agg(starts_at ORDER BY starts_at), '[]'::json) FROM episodes"
            f" WHERE alertname = '{name}' AND starts_at >= {bench._ts(since)}")
        return bench._epoch(got[0]) if got else None

    def ring_rows(self, since: float, until: float) -> list[dict]:
        """Every ledger row (card, reply, edit) of the window, with the root it named (E0)."""
        rows = self._json(
            "SELECT coalesce(json_agg(json_build_object('incident_id', incident_id, 'kind', kind,"
            " 'ring', ring, 'root', root_cause, 'sent_at', sent_at, 'body', body) ORDER BY id), '[]'::json)"
            f" FROM notification_log WHERE ok AND sent_at >= {bench._ts(since)} AND sent_at <= {bench._ts(until)}")
        out = []
        for r in rows or []:
            t = bench._epoch(r.get("sent_at"))
            if t is not None:
                out.append(dict(r, t=t))
        return out


class CompositeDeps(bench.LiveDeps):
    def __init__(self, args):
        super().__init__(args, db=CompositeDb(Path(args.env_file)))

    def alert_started(self, alertname: str, since: float):
        try:
            return self.db.alert_started(alertname, since)
        except bench.MeasureError:
            return None


def _sleep_until(deps, t: float) -> None:
    if t > deps.now():
        deps.sleep(t - deps.now())


def run_composite_trial(spec: Composite, trial: int, deps, run_id: str = "", hold_s: float = HOLD_S) -> dict:
    db = deps.db
    errors: list[str] = []
    t0 = deps.now()
    window_id = None
    try:
        window_id = db.open_window(run_id or f"comp-{int(t0)}", spec.name, trial, t0)
    except bench.MeasureError as exc:
        errors.append(f"test_windows: {exc}")

    started: list[tuple[Step, float]] = []
    detected: dict[str, float] = {}
    try:
        try:
            for step in spec.steps:
                if step.after:
                    fired = deps.wait_alert(step.after, DETECT_TIMEOUT_S)
                    _sleep_until(deps, fired + step.at_s)
                else:
                    _sleep_until(deps, t0 + step.at_s)
                deps.demo(step.scenario, "start")
                started.append((step, deps.now()))
            for step, _ in started:
                try:
                    detected[step.scenario] = deps.wait_alert(step.detect, DETECT_TIMEOUT_S)
                except TimeoutError:
                    pass
            # L46: the runner waits for the alerts one after the other, so the time it saw
            # one is not when it fired; ask for the alert's own start when the lab can tell.
            started_at = getattr(deps, "alert_started", None)
            if started_at is not None:
                for step, t_start in started:
                    if step.scenario in detected:
                        real = started_at(step.detect, t_start - 5.0)
                        if real is not None:
                            detected[step.scenario] = max(float(real), t_start)
            if detected:
                deps.sleep(hold_s)
        except TimeoutError as exc:
            errors.append(f"điều kiện kích hoạt không tới: {exc}")
        except Exception as exc:  # a failing start: stop what is running, record an error
            errors.append(f"{type(exc).__name__}: {exc}")
        finally:
            for step, _ in reversed(started):
                try:
                    deps.demo(step.scenario, "stop")
                except Exception as exc:
                    errors.append(f"không gỡ được {step.scenario}: {type(exc).__name__}")

        since = t0 - bench.TRIAL_SLACK_S
        deadline = deps.now() + bench._recovery_hold_s() + 600.0
        incidents: list[dict] = []
        while True:
            try:
                incidents = db.trial_incidents(since)
            except bench.MeasureError as exc:
                errors.append(str(exc))
                break
            if all(i.get("status") == "resolved" for i in incidents) or deps.now() >= deadline:
                break
            deps.sleep(POLL_S)
        try:
            rows = db.ring_rows(since, deps.now())
        except bench.MeasureError as exc:
            errors.append(str(exc))
            rows = []
    finally:
        if window_id is not None:
            try:
                db.close_window(window_id, deps.now())
            except bench.MeasureError as exc:
                errors.append(f"test_windows: {exc}")

    for msg in errors:
        sys.stderr.write(f"[ERROR] {spec.name} #{trial}: {msg}\n")
    rec = score(spec, trial, t0, started, detected, incidents, rows, errors)
    rec["hold_s"] = hold_s
    return rec


def score(spec, trial, t0, started, detected, incidents, rows, errors) -> dict:
    final_root = {int(i["id"]): str(i["root"]) for i in incidents}
    by_incident: dict[int, list] = {}
    for r in rows:
        by_incident.setdefault(int(r["incident_id"]), []).append(r)

    def first_ring(root):
        hits = [r for iid, rs in by_incident.items() if final_root.get(iid) == root
                for r in rs if r.get("ring")]
        return min(hits, key=lambda r: r["t"]) if hits else None

    def last_body(root):
        hits = [r for iid, rs in by_incident.items() if final_root.get(iid) == root for r in rs if r.get("body")]
        return max(hits, key=lambda r: r["t"])["body"] if hits else ""

    start_of = {step.scenario: t for step, t in started}
    faults = []
    for step in spec.steps:
        t_start = start_of.get(step.scenario)
        t_det = detected.get(step.scenario)
        ring = first_ring(step.root)
        faults.append({
            "scenario": step.scenario, "root": step.root,
            "started_s": round(t_start - t0, 1) if t_start is not None else bench.NA,
            "detected": 1 if t_det is not None else 0,
            "detect_s": round(t_det - t_start, 1) if t_det is not None and t_start is not None else bench.NA,
            "card_s": round(ring["t"] - t_start, 1) if ring and t_start is not None else bench.NA,
            "first_root_ok": (1 if ring["root"] == step.root else 0) if ring else bench.NA,
        })

    observed = tuple(sorted(set(final_root.values())))
    precursor_ok = bench.NA
    if spec.precursor:
        root, signal = spec.precursor
        precursor_ok = 1 if PRECURSOR_PREFIX in last_body(root) and signal in last_body(root) else 0
    elif spec.no_precursor_on:
        precursor_ok = 0 if any(PRECURSOR_PREFIX in last_body(r) for r in spec.no_precursor_on) else 1
    return {
        "composite": spec.name, "group": spec.group, "trial": trial,
        "t0_iso": bench._iso_from_epoch(t0),
        "expected_roots": ",".join(spec.expected_roots), "observed_roots": ",".join(observed),
        "roots_ok": 1 if observed == spec.expected_roots else 0,
        "rings": sum(1 for r in rows if r.get("ring")),
        "precursor_ok": precursor_ok,
        "measure_error": 1 if errors else 0,
        "faults": faults,
    }


# -- Engine / B1 / B2, fault by fault (L43) -------------------------------------------------

ARMS = ("Engine", "B1", "B2")
TRIAL_BEFORE_S = 30.0
TRIAL_MAX_S = 1800.0


def _trial_spans(records: list) -> list:
    ordered = sorted(records, key=lambda r: bench._epoch(r["t0_iso"]))
    spans = []
    for i, rec in enumerate(ordered):
        t0 = bench._epoch(rec["t0_iso"])
        hi = t0 + TRIAL_MAX_S
        if i + 1 < len(ordered):
            hi = min(hi, bench._epoch(ordered[i + 1]["t0_iso"]) - TRIAL_BEFORE_S)
        spans.append((rec, t0, t0 - TRIAL_BEFORE_S, hi))
    return spans


def _step_starts(spec: Composite, rec: dict, t0: float) -> dict:
    """Real start of each step when the run recorded it (L43), else the planned offset."""
    recorded = {f.get("scenario"): f.get("started_s") for f in rec.get("faults") or []}
    starts = {}
    for step in spec.steps:
        got = recorded.get(step.scenario)
        if isinstance(got, (int, float)):
            starts[step.scenario] = t0 + float(got)
        elif step.after is None:
            starts[step.scenario] = t0 + step.at_s
        else:
            starts[step.scenario] = None   # after_firing without a record: unknown
    return starts


def compare(records: list, sink: list, ledger: list, incidents: list) -> list:
    final_root = {int(i["id"]): str(i["root"]) for i in incidents}
    rows = []
    for rec, t0, lo, hi in _trial_spans(records):
        spec = COMPOSITES.get(rec["composite"])
        if spec is None:
            continue
        starts = _step_starts(spec, rec, t0)
        rings = [r for r in ledger if lo <= r["t"] <= hi]
        msgs = [m for m in sink if lo <= float(m["received_at"]) <= hi]
        detects = {s.detect for s in spec.steps}
        for step in spec.steps:
            start = starts[step.scenario]
            base = {"composite": spec.name, "trial": rec.get("trial", ""), "scenario": step.scenario,
                    "root": step.root}
            hits = sorted(r["t"] for r in rings if r.get("ring") and final_root.get(int(r["incident_id"])) == step.root)
            rows.append(dict(base, arm="Engine",
                             told_s=round(hits[0] - start, 1) if hits and start is not None else bench.NA,
                             masked=0 if hits else 1, mixed=bench.NA,
                             trial_rings=sum(1 for r in rings if r.get("ring"))))
            for arm in ("B1", "B2"):
                mine = sorted((m for m in msgs if m.get("arm", "B1") == arm), key=lambda m: float(m["received_at"]))
                told = None
                for m in mine:
                    body = m.get("body") or {}
                    firing = {a["labels"].get("alertname") for a in body.get("alerts", [])
                              if a.get("status") == "firing"}
                    if body.get("status") == "firing" and step.detect in firing:
                        told = (float(m["received_at"]), firing)
                        break
                rows.append(dict(base, arm=arm,
                                 told_s=round(told[0] - start, 1) if told and start is not None else bench.NA,
                                 masked=0 if told else 1,
                                 mixed=(1 if told and (told[1] & detects) - {step.detect} else 0) if told else bench.NA,
                                 trial_rings=len(mine)))
    return rows


def _median(values: list):
    vals = sorted(v for v in values if isinstance(v, (int, float)))
    if not vals:
        return bench.NA
    mid = len(vals) // 2
    return vals[mid] if len(vals) % 2 else round((vals[mid - 1] + vals[mid]) / 2, 1)


def render_compare(rows: list) -> str:
    out = ["| Kịch bản | Lỗi | Bên | n | Báo sau (s, trung vị) | Bị che | Bị trộn | Chuông/lần thử (TB) |",
           "|---|---|---|---|---|---|---|---|"]
    keys = []
    for r in rows:
        k = (r["composite"], r["scenario"], r["arm"])
        if k not in keys:
            keys.append(k)
    for comp_name, scenario, arm in keys:
        mine = [r for r in rows if (r["composite"], r["scenario"], r["arm"]) == (comp_name, scenario, arm)]
        mixed = [r["mixed"] for r in mine if isinstance(r["mixed"], int)]
        rings = [r["trial_rings"] for r in mine]
        out.append(f"| {comp_name} | {scenario} | {arm} | {len(mine)} | {_median([r['told_s'] for r in mine])}"
                   f" | {sum(r['masked'] for r in mine)}/{len(mine)}"
                   f" | {f'{sum(mixed)}/{len(mixed)}' if mixed else '-'}"
                   f" | {round(sum(rings) / len(rings), 1) if rings else '-'} |")
    return "\n".join(out) + "\n"


def read_records(paths: list) -> list:
    records = []
    for path in paths:
        with Path(path).open(encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                if str(row.get("measure_error", "0")).strip() == "1":
                    sys.stderr.write(f"[BỎ] {row['composite']} #{row.get('trial')}: lần thử lỗi đo, không so sánh\n")
                    continue
                row["faults"] = json.loads(row.get("faults") or "[]")
                records.append(row)
    return records


def load_compare_inputs(records: list, env_file: Path) -> tuple:
    import eval_rq2
    db = CompositeDb(env_file)
    spans = _trial_spans(records)
    lo, hi = min(s[2] for s in spans), max(s[3] for s in spans)
    ledger = db.ring_rows(lo, hi)
    ids = sorted({int(r["incident_id"]) for r in ledger}) or [0]
    incidents = db._json("SELECT coalesce(json_agg(json_build_object('id', id, 'root', root_cause)), '[]'::json)"
                         f" FROM incidents WHERE id IN ({','.join(map(str, ids))})") or []
    sink = eval_rq2.load_sink(env_file) or []
    return sink, ledger, incidents


FIELDS = ("composite", "group", "trial", "t0_iso", "expected_roots", "observed_roots", "roots_ok",
          "rings", "precursor_ok", "measure_error", "dirty_start", "hold_s", "faults")


def write_csv(records: list[dict], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=FIELDS, restval="")
        w.writeheader()
        for rec in records:
            w.writerow(dict(rec, faults=json.dumps(rec["faults"], ensure_ascii=False)))


def _plan(spec: Composite) -> str:
    lines = [f"{spec.name} [{spec.group}] {spec.description}"]
    for s in spec.steps:
        when = f"sau khi {s.after} bắn +{s.at_s:.0f}s" if s.after else f"t0+{s.at_s:.0f}s"
        lines.append(f"  {when:<34} demo.sh {s.scenario:<13} chờ {s.detect:<22} gốc mong đợi {s.root}")
    lines.append(f"  giữ (mặc định) {HOLD_S:.0f}s sau lần phát hiện cuối, gỡ ngược; gốc mong đợi: {', '.join(spec.expected_roots)}")
    return "\n".join(lines)


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("-s", "--scenarios", default="all", help="tên, cách nhau dấu phẩy, hoặc all / W1 / W2 / W3 / E4 / storm")
    p.add_argument("-n", type=int, default=3)
    p.add_argument("--vm2-ssh", default="vm2")
    p.add_argument("--ec2-ssh", default="ec2")
    p.add_argument("--prom-url", default="http://127.0.0.1:9090")
    p.add_argument("--env-file", default=str(bench.ROOT / ".env"))
    p.add_argument("--cooldown", type=float, default=300.0)
    p.add_argument("--hold", type=float, default=HOLD_S,
                   help=f"giây giữ lỗi sau lần phát hiện cuối (mặc định {HOLD_S:.0f}, tối đa {MAX_HOLD_S:.0f})")
    p.add_argument("--out", default=str(bench.ROOT / "evidence/composite.csv"))
    p.add_argument("--list", action="store_true")
    p.add_argument("--dry-run", action="store_true", help="in kế hoạch, không đụng vào lab")
    p.add_argument("--compare", metavar="CSV[,CSV]",
                   help="so sánh Engine / B1 / B2 từng lỗi trên các lần thử đã ghi (đọc DB và am-sink trên VM1)")
    p.add_argument("--md-out", help="ghi bảng so sánh ra file Markdown")
    args = p.parse_args(argv)
    if not 0 <= args.hold <= MAX_HOLD_S:
        p.error(f"--hold phải từ 0 đến {MAX_HOLD_S:.0f} giây")

    if args.compare:
        records = read_records([x for x in args.compare.split(",") if x.strip()])
        table = render_compare(compare(records, *load_compare_inputs(records, Path(args.env_file))))
        if args.md_out:
            Path(args.md_out).write_text(table, encoding="utf-8")
        print(table)
        return 0

    names = [x.strip() for x in args.scenarios.split(",") if x.strip()]
    if names == ["all"]:
        selected = list(COMPOSITES.values())
    else:
        selected = [c for c in COMPOSITES.values() if c.name in names or c.group in names]
        unknown = set(names) - {c.name for c in selected} - {c.group for c in selected}
        if unknown:
            p.error(f"không có kịch bản: {', '.join(sorted(unknown))}")
    if args.list or args.dry_run:
        print("\n\n".join(_plan(c) for c in selected))
        if args.dry_run:
            print(f"\n{len(selected)} kịch bản × n={args.n}; nghỉ ≥ {args.cooldown:.0f}s giữa các lần và chờ hết sự cố.")
        return 0

    deps = CompositeDeps(args)
    run_id = time.strftime("comp-%Y%m%dT%H%M%SZ", time.gmtime())
    records: list[dict] = []
    prev_resolved = None
    for spec in selected:
        for trial in range(1, args.n + 1):
            dirty = bench.wait_cooldown(deps, args.cooldown, prev_resolved=prev_resolved)
            print(f"[{time.strftime('%H:%M:%S')}] {spec.name} #{trial}/{args.n} bắt đầu", flush=True)
            rec = run_composite_trial(spec, trial, deps, run_id=run_id, hold_s=args.hold)
            rec["dirty_start"] = dirty
            records.append(rec)
            prev_resolved = deps.now()
            write_csv(records, Path(args.out))
            print(f"[{time.strftime('%H:%M:%S')}] {spec.name} #{trial} xong: gốc {rec['observed_roots'] or '-'}"
                  f" (đúng={rec['roots_ok']}), chuông {rec['rings']}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
