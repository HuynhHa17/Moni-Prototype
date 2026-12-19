"""Append-only 48h @ 1m SQLite ring buffer stored in ``/data/series.sqlite``.

Tracks per-series ``first_ts``, ``last_ts``, and ``backfilled`` flags so:
1. Newly appearing series (or hosts reconnecting after a VPN outage) each get their own
   one-time 48h backfill without losing history because another host was scraped earlier.
2. Genuinely new services (whose backfilled history in Prometheus starts recently) are
   distinguished from old services, allowing ``MlService`` to detect service additions
   and reset host baselines instead of firing false anomalies.
"""

from __future__ import annotations

from dataclasses import dataclass
import json
import math
from pathlib import Path
import sqlite3
import threading
from typing import Mapping, Sequence
import numpy as np

DEFAULT_RETENTION_S = 48.0 * 3600.0  # 48 hours at 1m resolution -> <= 2880 points/series


def canonical_series_key(kind: str, labels: Mapping[str, str]) -> str:
    """Stable identifier ``kind|k1=v1,k2=v2`` excluding transient scrape labels."""
    items = sorted((str(k), str(v)) for k, v in labels.items() if k != "__name__")
    encoded = ",".join(f"{k}={v}" for k, v in items)
    return f"{kind}|{encoded}"


@dataclass(frozen=True)
class StoredSeries:
    series_key: str
    kind: str
    labels: dict[str, str]
    timestamps: np.ndarray
    values: np.ndarray
    first_seen_ts: float
    last_ts: float
    backfilled: bool


class RingStore:
    """Thread-safe incremental time-series ring buffer backed by SQLite (60s grid)."""

    def __init__(self, db_path: str | Path = ":memory:", retention_s: float = DEFAULT_RETENTION_S):
        self.db_path = str(db_path)
        self.retention_s = float(retention_s)
        self._lock = threading.RLock()
        if self.db_path != ":memory:":
            Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS series_meta (
                    series_key    TEXT PRIMARY KEY,
                    kind          TEXT NOT NULL,
                    labels_json   TEXT NOT NULL,
                    first_seen_ts REAL NOT NULL,
                    last_ts       REAL NOT NULL,
                    backfilled    INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS samples (
                    series_key  TEXT NOT NULL,
                    ts          REAL NOT NULL,
                    val         REAL NOT NULL,
                    PRIMARY KEY (series_key, ts)
                );
                CREATE INDEX IF NOT EXISTS idx_samples_ts ON samples (ts);
                CREATE TABLE IF NOT EXISTS query_watermarks (
                    query_kind  TEXT PRIMARY KEY,
                    last_ts     REAL NOT NULL
                );
                """
            )
            # Online migration if an older series_meta table exists without first_seen_ts/backfilled
            cols = {r[1] for r in self._conn.execute("PRAGMA table_info(series_meta)").fetchall()}
            if "first_seen_ts" not in cols:
                self._conn.execute("ALTER TABLE series_meta ADD COLUMN first_seen_ts REAL NOT NULL DEFAULT 0")
            if "backfilled" not in cols:
                self._conn.execute("ALTER TABLE series_meta ADD COLUMN backfilled INTEGER NOT NULL DEFAULT 0")
            self._conn.commit()

    def check_health(self) -> None:
        """Verify SQLite connection and write-lock readiness (raises sqlite3.Error on failure)."""
        with self._lock:
            row = self._conn.execute("SELECT 1").fetchone()
            if not row or row[0] != 1:
                raise sqlite3.OperationalError("SQLite SELECT 1 failed")

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def query_watermark(self, query_kind: str) -> float | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT last_ts FROM query_watermarks WHERE query_kind = ?",
                (query_kind,),
            ).fetchone()
            return float(row[0]) if row is not None else None

    def set_query_watermark(self, query_kind: str, last_ts: float) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO query_watermarks (query_kind, last_ts)
                VALUES (?, ?)
                ON CONFLICT(query_kind) DO UPDATE SET last_ts = MAX(query_watermarks.last_ts, excluded.last_ts)
                """,
                (query_kind, float(last_ts)),
            )
            self._conn.commit()

    def series_state(self, kind: str, labels: Mapping[str, str]) -> tuple[float | None, bool]:
        """Return ``(last_ts, backfilled)`` for a specific series, or ``(None, False)`` if unknown."""
        clean_labels = {str(k): str(v) for k, v in labels.items() if k != "__name__"}
        skey = canonical_series_key(kind, clean_labels)
        with self._lock:
            row = self._conn.execute(
                "SELECT last_ts, backfilled FROM series_meta WHERE series_key = ?",
                (skey,),
            ).fetchone()
            if row is None:
                return None, False
            return float(row[0]), bool(row[1])

    def mark_backfilled(self, kind: str, labels: Mapping[str, str]) -> None:
        clean_labels = {str(k): str(v) for k, v in labels.items() if k != "__name__"}
        skey = canonical_series_key(kind, clean_labels)
        with self._lock:
            self._conn.execute(
                "UPDATE series_meta SET backfilled = 1 WHERE series_key = ?",
                (skey,),
            )
            self._conn.commit()

    def append(
        self,
        kind: str,
        labels: Mapping[str, str],
        timestamps: Sequence[float],
        values: Sequence[float],
        now: float | None = None,
        align_step_s: float = 60.0,
        backfilled: bool = False,
    ) -> str:
        """Append finite ``(ts, val)`` samples snapped to ``align_step_s`` (60s grid)."""
        clean_labels = {str(k): str(v) for k, v in labels.items() if k != "__name__"}
        skey = canonical_series_key(kind, clean_labels)

        # Snap timestamps to uniform step grid so 30s instant checks never double sample density.
        bucketed: dict[float, float] = {}
        for t, v in zip(timestamps, values):
            ft, fv = float(t), float(v)
            if not (math.isfinite(ft) and math.isfinite(fv)):
                continue
            if align_step_s > 0:
                ft = math.floor(ft / align_step_s) * align_step_s
            bucketed[ft] = fv

        if not bucketed:
            return skey

        rows = [(skey, ts_k, val_v) for ts_k, val_v in sorted(bucketed.items())]
        min_ts = rows[0][1]
        max_ts = rows[-1][1]
        cutoff = (float(now) if now is not None else max_ts) - self.retention_s
        bf_int = 1 if backfilled else 0

        with self._lock:
            self._conn.executemany(
                "INSERT OR REPLACE INTO samples (series_key, ts, val) VALUES (?, ?, ?)",
                rows,
            )
            self._conn.execute(
                """
                INSERT INTO series_meta (series_key, kind, labels_json, first_seen_ts, last_ts, backfilled)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(series_key) DO UPDATE SET
                    labels_json = excluded.labels_json,
                    first_seen_ts = CASE
                        WHEN series_meta.first_seen_ts <= 0 THEN excluded.first_seen_ts
                        ELSE MIN(series_meta.first_seen_ts, excluded.first_seen_ts)
                    END,
                    last_ts = MAX(series_meta.last_ts, excluded.last_ts),
                    backfilled = MAX(series_meta.backfilled, excluded.backfilled)
                """,
                (skey, kind, json.dumps(clean_labels, sort_keys=True), min_ts, max_ts, bf_int),
            )
            self._conn.execute(
                "DELETE FROM samples WHERE series_key = ? AND ts < ?",
                (skey, cutoff),
            )
            self._conn.commit()
        return skey

    def prune(self, now: float) -> None:
        cutoff = float(now) - self.retention_s
        with self._lock:
            self._conn.execute("DELETE FROM samples WHERE ts < ?", (cutoff,))
            self._conn.execute(
                "DELETE FROM series_meta WHERE series_key NOT IN (SELECT DISTINCT series_key FROM samples)"
            )
            self._conn.commit()

    def load_by_kind(self, kind: str) -> list[StoredSeries]:
        with self._lock:
            metas = self._conn.execute(
                "SELECT series_key, labels_json, first_seen_ts, last_ts, backfilled "
                "FROM series_meta WHERE kind = ? ORDER BY series_key",
                (kind,),
            ).fetchall()
            out: list[StoredSeries] = []
            for skey, ljson, first_ts, last_ts, bf in metas:
                pts = self._conn.execute(
                    "SELECT ts, val FROM samples WHERE series_key = ? ORDER BY ts ASC",
                    (skey,),
                ).fetchall()
                if not pts:
                    continue
                ts = np.asarray([p[0] for p in pts], dtype=np.float64)
                ys = np.asarray([p[1] for p in pts], dtype=np.float64)
                eff_first = float(first_ts) if float(first_ts) > 0 else float(ts[0])
                out.append(
                    StoredSeries(
                        series_key=skey,
                        kind=kind,
                        labels=json.loads(ljson),
                        timestamps=ts,
                        values=ys,
                        first_seen_ts=eff_first,
                        last_ts=float(last_ts),
                        backfilled=bool(bf),
                    )
                )
            return out

    def series_count(self) -> int:
        with self._lock:
            row = self._conn.execute("SELECT COUNT(*) FROM series_meta").fetchone()
            return int(row[0]) if row else 0
