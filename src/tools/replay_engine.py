#!/usr/bin/env python3
"""Replay lab alerts through Engine variants (L41, ablation of docs/rq2-protocol.md §5).

    export  read the Engine history on VM1 (events + episodes, evidence snapshots, the DAG,
            test_windows) for a time range and write one JSONL dump;
    run     feed the dump to a fresh Engine on a temporary SQLite database with a simulated
            clock, once per variant, and score every test window.

Faithful to the lab where it can be:
* every receipt of an alert is replayed at its received_at, grouped as Alertmanager sent it;
* the timer ticks every TICK_S (the live ticker flushes every 1 s and refreshes every 5 s);
* Watchdog, which the Engine does not store, is re-created every WATCHDOG_S (repeat_interval 1m);
* E1 evidence comes from the snapshots stored live (evidence_snapshots): a variant never
  sees a snapshot the live Engine did not take. Data recorded before L32 has none, so on it
  every variant with E1 behaves like v1: say so in the report;
* Telegram is a recorder: nothing leaves the machine.

    python3 src/tools/replay_engine.py export --since 2026-12-14T02:00:00Z --until 2026-12-14T05:00:00Z \\
        --out evidence/replay-20261214.jsonl        (on VM1, from the repo, with sudo for docker)
    python3 src/tools/replay_engine.py run --in evidence/replay-20261214.jsonl --out evidence/replay.csv
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import sqlite3
import sys
import tempfile
from pathlib import Path

TOOLS = Path(__file__).resolve().parent
sys.path.insert(0, str(TOOLS))
sys.path.insert(0, str(TOOLS.parents[1] / "src/engine"))
import eval_benchmark as bench  # noqa: E402
import eval_composite as comp  # noqa: E402
import engine as engmod  # noqa: E402
from core import dag as dagmod  # noqa: E402
from core.clock import SimulatedClock, format_time, parse_time  # noqa: E402
from core.evidence import Snapshot  # noqa: E402
from delivery.notifier import LogOnlyTelegram, Notifier  # noqa: E402
from storage import store  # noqa: E402

TICK_S = 5.0
WATCHDOG_S = 60.0
TAIL_S = 1200.0       # after the last event: recovery hold (900 s) + margin
WINDOW_SLACK_S = 5.0
SNAPSHOT_LOOKAHEAD_S = 2.0   # live, the snapshot is taken while the alert is handled

VARIANTS = {
    "v2": {"MONI_E1": True, "MONI_E3": True, "MONI_E4": True},
    "no-e1": {"MONI_E1": False, "MONI_E3": True, "MONI_E4": True},
    "no-e3": {"MONI_E1": True, "MONI_E3": False, "MONI_E4": True},
    "no-e4": {"MONI_E1": True, "MONI_E3": True, "MONI_E4": False},
    "v1": {"MONI_E1": False, "MONI_E3": False, "MONI_E4": False},
}


class ReplayProbe:
    """E1 probe that answers with the latest snapshot the live Engine stored at or before now."""

    def __init__(self, snapshots: list[dict]):
        self.snapshots = sorted(snapshots, key=lambda s: s["taken_at"])

    def take(self, now: float) -> Snapshot:
        best = None
        for snap in self.snapshots:
            if snap["taken_at"] <= now + SNAPSHOT_LOOKAHEAD_S:
                best = snap
            else:
                break
        if best is None:
            raise LookupError("chưa có ảnh bằng chứng nào trước thời điểm này")
        # The live Engine took it for this very receipt, a fraction of a second later.
        return Snapshot(taken_at=min(float(best["taken_at"]), now), series=list(best["series"]))


def _of(dump, kind):
    return [x for x in dump if x.get("type") == kind]


def _alert(ev: dict) -> dict:
    labels = dict(ev["labels"])
    return {"status": ev["status"], "fingerprint": ev["fingerprint"], "starts_at": ev["starts_at"],
            "ends_at": ev.get("ends_at"), "alertname": labels["alertname"], "host": labels.get("host"),
            "service": labels.get("service"), "severity": labels.get("severity"), "labels": labels,
            "annotations": ev.get("annotations") or {}}


def build_engine(dump: list, variant: str, db_path: Path, clock=None):
    dags = _of(dump, "dag")
    if not dags:
        raise ValueError("bản dump không có DAG")
    dag = dagmod.load_topology(dags[-1]["dag"])
    clock = clock or SimulatedClock(0.0)
    store.init_db(str(db_path))
    notifier = Notifier(LogOnlyTelegram(), "replay", clock)
    engine = engmod.Engine(str(db_path), clock=clock, dag=dag, notifier=notifier, metrics=engmod_metrics())
    switches = VARIANTS[variant]
    engine.evidence_enabled = switches["MONI_E1"]
    engine.precursors_enabled = switches["MONI_E3"]
    engine.promote_lost_observation = switches["MONI_E4"]
    engine.evidence_probe = ReplayProbe(_of(dump, "snapshot"))
    return engine


def engmod_metrics():
    import app
    return app.Metrics()


def run(dump: list, variant: str) -> Path:
    """Replay the dump through one variant; returns the SQLite file holding its history."""
    events = sorted(_of(dump, "event"), key=lambda e: parse_time(e["received_at"]))
    if not events:
        raise ValueError("bản dump không có cảnh báo nào")
    db_path = Path(tempfile.mkdtemp(prefix=f"replay-{variant}-")) / "history.db"
    start = parse_time(events[0]["received_at"]) - 1.0
    clock = SimulatedClock(start)
    engine = build_engine(dump, variant, db_path, clock)

    batches: list[tuple[float, str, list]] = []
    for ev in events:
        t = parse_time(ev["received_at"])
        key = ev.get("group_key") or ""
        if batches and batches[-1][0] == t and batches[-1][1] == key:
            batches[-1][2].append(_alert(ev))
        else:
            batches.append((t, key, [_alert(ev)]))

    last_watchdog = [start - WATCHDOG_S]

    def advance_to(t: float) -> None:
        while clock.now() + TICK_S <= t:
            clock.advance(TICK_S)
            if clock.now() - last_watchdog[0] >= WATCHDOG_S:
                last_watchdog[0] = clock.now()
                engine.process("watchdog", [_watchdog(clock.now())])
            engine.tick()
        if t > clock.now():
            clock.advance(t - clock.now())

    for t, key, alerts in batches:
        advance_to(t)
        engine.process(key, alerts)
    advance_to(batches[-1][0] + TAIL_S)
    engine.notifier.flush(engine.connect, force=True)
    return db_path


def _watchdog(now: float) -> dict:
    labels = {"alertname": "Watchdog", "severity": "none"}
    return {"status": "firing", "fingerprint": "watchdog", "starts_at": format_time(now), "ends_at": None,
            "alertname": "Watchdog", "host": None, "service": None, "severity": "none",
            "labels": labels, "annotations": {}}


# Windows written by demo.sh carry the demo name (one fault, scenario label of its case).
DEMO_EXPECTED = {
    "vpn-cut": ("vpn-tunnel",), "db-down": ("workload-db",), "caddy-down": ("cloud-ingress",),
    "gpu-lost": ("gpu-0",), "gpu-overheat": ("anomaly:gpu-0",), "gpu-ecc": ("anomaly:gpu-0",),
    "disk-full": ("anomaly:workload-vm2",), "cpu-high": ("anomaly:workload-vm2",),
    "mem-high": ("anomaly:workload-vm2",), "net-loss": ("anomaly:workload-vm2",),
    "icmp-drop": ("anomaly:workload-vm2",), "vm2-net-cut": ("workload-vm2",),
}


def _expected(scenario: str) -> tuple:
    if scenario in DEMO_EXPECTED:
        return DEMO_EXPECTED[scenario]
    if scenario in comp.COMPOSITES:
        return comp.COMPOSITES[scenario].expected_roots
    if scenario in bench.SCENARIOS:
        return tuple(sorted(bench.SCENARIOS[scenario].expected_roots))
    return ()


def score(dump: list, db_path: Path, variant: str) -> list[dict]:
    conn = sqlite3.connect(str(db_path))
    try:
        incidents = conn.execute("SELECT id, root_cause, t0 FROM incidents ORDER BY id").fetchall()
        ledger = conn.execute("SELECT incident_id, kind, ring, root_cause, sent_at, body FROM notification_log"
                              " WHERE ok ORDER BY id").fetchall()
    finally:
        conn.close()
    rows = []
    windows = sorted(_of(dump, "window"), key=lambda w: parse_time(w["started_at"]))
    for index, win in enumerate(windows):
        lo = parse_time(win["started_at"]) - WINDOW_SLACK_S
        if win.get("ended_at"):
            hi = parse_time(win["ended_at"])
        elif index + 1 < len(windows):   # never closed (demo stop skipped): up to the next one
            hi = parse_time(windows[index + 1]["started_at"]) - WINDOW_SLACK_S
        else:
            hi = float("inf")
        if not any(lo <= parse_time(ev["received_at"]) <= hi for ev in _of(dump, "event")):
            continue  # outside the exported range: not measured, not a 0
        mine = {int(i): root for i, root, t0 in incidents if lo <= parse_time(t0) <= hi}
        rings = [(int(iid), root, parse_time(at)) for iid, kind, ring, root, at, _ in ledger
                 if int(iid) in mine and ring]
        last_body = {}
        for iid, _, _, _, _, body in ledger:   # ordered by id: the last write wins
            if int(iid) in mine and body:
                last_body[mine[int(iid)]] = body
        precursor_ok = _precursor_ok(win.get("scenario", ""), last_body)
        firsts = {}
        for iid, root, t in sorted(rings, key=lambda r: r[2]):
            firsts.setdefault(iid, (root, t))
        observed = tuple(sorted(set(mine.values())))
        expected = _expected(win.get("scenario", ""))
        first_ok = [1 if firsts[i][0] == mine[i] else 0 for i in firsts if mine[i] in expected] if expected else []
        rows.append({
            "window_id": win.get("id", ""), "scenario": win.get("scenario", ""), "trial": win.get("trial", ""),
            "variant": variant, "expected_roots": ",".join(expected), "observed_roots": ",".join(observed),
            "roots_ok": (1 if observed == expected else 0) if expected else bench.NA,
            "rings": len(rings),
            "first_root_ok": (1 if first_ok and all(first_ok) else 0) if expected else bench.NA,
            "first_card_s": round(min(t for _, t in firsts.values()) - parse_time(win["started_at"]), 1)
            if firsts else bench.NA,
            "precursor_ok": precursor_ok,
        })
    return rows


FIELDS = ("window_id", "scenario", "trial", "variant", "expected_roots", "observed_roots", "roots_ok",
          "rings", "first_root_ok", "first_card_s", "precursor_ok")


def _precursor_ok(scenario: str, last_body: dict):
    """L51: the composite's precursor rule, checked on each root's last card text."""
    spec = comp.COMPOSITES.get(scenario)
    if spec is None or not (spec.precursor or spec.no_precursor_on):
        return bench.NA
    if spec.precursor:
        root, signal = spec.precursor
        body = last_body.get(root, "")
        return 1 if comp.PRECURSOR_PREFIX in body and signal in body else 0
    return 0 if any(comp.PRECURSOR_PREFIX in last_body.get(r, "") for r in spec.no_precursor_on) else 1


def table(rows: list[dict]) -> str:
    """Fixed-width text table (column(1) merges empty CSV cells)."""
    cols = ("window_id", "scenario", "variant", "expected_roots", "observed_roots", "roots_ok", "rings",
            "first_root_ok", "first_card_s", "precursor_ok")
    cells = [[str(r.get(c, "")) if r.get(c, "") != "" else "-" for c in cols] for r in rows]
    widths = [max(len(c), *(len(row[i]) for row in cells)) if cells else len(c) for i, c in enumerate(cols)]
    fmt = "  ".join("{:<%d}" % w for w in widths)
    return "\n".join([fmt.format(*cols)] + [fmt.format(*row) for row in cells])


# -- export (on VM1) ------------------------------------------------------------------------

def export(db, since: str, until: str) -> list[dict]:
    lo, hi = bench._ts(parse_time(since)), bench._ts(parse_time(until))
    out: list[dict] = []
    dag = db._json(f"SELECT dag_json FROM dag_snapshots WHERE created_at <= {hi} ORDER BY created_at DESC LIMIT 1")
    if not dag:
        raise bench.MeasureError("không có dag_snapshots trước mốc --until")
    out.append({"type": "dag", "dag": {"nodes": dag["nodes"]}})
    for w in db._json(
            "SELECT coalesce(json_agg(json_build_object('id', id, 'scenario', scenario, 'trial', trial,"
            " 'started_at', started_at, 'ended_at', ended_at) ORDER BY started_at), '[]'::json)"
            f" FROM test_windows WHERE started_at < {hi} AND coalesce(ended_at, now()) > {lo}") or []:
        out.append(dict(w, type="window"))
    for s in db._json(
            "SELECT coalesce(json_agg(snapshot_json ORDER BY taken_at), '[]'::json) FROM evidence_snapshots"
            f" WHERE taken_at >= extract(epoch FROM {lo}) - 60 AND taken_at <= extract(epoch FROM {hi})") or []:
        out.append({"type": "snapshot", "taken_at": s["taken_at"], "series": s["series"]})
    for ev in db._json(
            "SELECT coalesce(json_agg(json_build_object('received_at', ev.received_at, 'group_key', ev.group_key,"
            " 'status', ev.status, 'ends_at', ev.ends_at, 'fingerprint', e.fingerprint, 'starts_at', e.starts_at,"
            " 'labels', e.labels_json, 'annotations', e.annotations_json) ORDER BY ev.received_at, ev.id), '[]'::json)"
            " FROM events ev JOIN episodes e ON e.id = ev.episode_id"
            f" WHERE ev.received_at >= {lo} AND ev.received_at < {hi} AND substr(e.fingerprint, 1, 5) <> 'seed-'") or []:
        out.append(dict(ev, type="event"))
    return out


TIME_KEYS = ("received_at", "starts_at", "ends_at", "started_at", "ended_at")


def normalize(dump: list) -> list:
    """PostgreSQL drops trailing zeros of fractions ('.74'): Python 3.10 cannot read that."""
    out = []
    for item in dump:
        item = dict(item)
        for key in TIME_KEYS:
            if isinstance(item.get(key), str) and item[key]:
                item[key] = bench._iso_for_py310(item[key])
        out.append(item)
    return out


def _read(path: Path) -> list[dict]:
    return normalize([json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()])


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    e = sub.add_parser("export")
    e.add_argument("--since", required=True)
    e.add_argument("--until", required=True)
    e.add_argument("--env-file", default=str(bench.ROOT / ".env"))
    e.add_argument("--out", required=True)
    r = sub.add_parser("run")
    r.add_argument("--in", dest="inp", required=True)
    r.add_argument("--variants", default=",".join(VARIANTS))
    r.add_argument("--out", required=True)
    args = p.parse_args(argv)

    if args.cmd == "export":
        dump = normalize(export(bench.LiveDb(Path(args.env_file)), args.since, args.until))
        out = Path(args.out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text("\n".join(json.dumps(x, ensure_ascii=False) for x in dump) + "\n", encoding="utf-8")
        kinds = {k: len(_of(dump, k)) for k in ("event", "snapshot", "window")}
        print(f"đã ghi {out}: {kinds['event']} lượt nhận cảnh báo, {kinds['snapshot']} ảnh bằng chứng,"
              f" {kinds['window']} cửa sổ thử nghiệm")
        return 0

    logging.getLogger().setLevel(logging.WARNING)
    dump = _read(Path(args.inp))
    rows: list[dict] = []
    for variant in [v.strip() for v in args.variants.split(",") if v.strip()]:
        if variant not in VARIANTS:
            p.error(f"không có biến thể {variant}; có: {', '.join(VARIANTS)}")
        rows += score(dump, run(dump, variant), variant)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=FIELDS)
        w.writeheader()
        w.writerows(rows)
    print(f"đã ghi {out}: {len(rows)} dòng\n")
    print(table(rows))
    return 0


if __name__ == "__main__":
    sys.exit(main())
