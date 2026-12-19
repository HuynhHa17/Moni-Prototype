"""Append-only 48h @ 1m SQLite ring buffer stored in ``/data/series.sqlite``.

Keeps a per-series watermark ``last_ts`` so ``prom_client`` only pulls newly arrived
samples since the previous cycle instead of re-querying multi-day histories on VM1.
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


class RingStore:
    """Thread-safe incremental time-series ring buffer backed by SQLite."""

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
                    series_key  TEXT PRIMARY KEY,
                    kind        TEXT NOT NULL,
                    labels_json TEXT NOT NULL,
                    last_ts     REAL NOT NULL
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
            self._conn.commit()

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

    def append(
        self,
        kind: str,
        labels: Mapping[str, str],
        timestamps: Sequence[float],
        values: Sequence[float],
        now: float | None = None,
    ) -> str:
        """Append finite ``(ts, val)`` samples and update watermark."""
        clean_labels = {str(k): str(v) for k, v in labels.items() if k != "__name__"}
        skey = canonical_series_key(kind, clean_labels)
        rows = [
            (skey, float(t), float(v))
            for t, v in zip(timestamps, values)
            if math.isfinite(float(t)) and math.isfinite(float(v))
        ]
        if not rows:
            return skey

        max_ts = max(r[1] for r in rows)
        cutoff = (float(now) if now is not None else max_ts) - self.retention_s

        with self._lock:
            self._conn.executemany(
                "INSERT OR REPLACE INTO samples (series_key, ts, val) VALUES (?, ?, ?)",
                rows,
            )
            self._conn.execute(
                """
                INSERT INTO series_meta (series_key, kind, labels_json, last_ts)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(series_key) DO UPDATE SET
                    labels_json = excluded.labels_json,
                    last_ts = MAX(series_meta.last_ts, excluded.last_ts)
                """,
                (skey, kind, json.dumps(clean_labels, sort_keys=True), max_ts),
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
                "SELECT series_key, labels_json FROM series_meta WHERE kind = ? ORDER BY series_key",
                (kind,),
            ).fetchall()
            out: list[StoredSeries] = []
            for skey, ljson in metas:
                pts = self._conn.execute(
                    "SELECT ts, val FROM samples WHERE series_key = ? ORDER BY ts ASC",
                    (skey,),
                ).fetchall()
                if not pts:
                    continue
                ts = np.asarray([p[0] for p in pts], dtype=np.float64)
                ys = np.asarray([p[1] for p in pts], dtype=np.float64)
                out.append(StoredSeries(skey, kind, json.loads(ljson), ts, ys))
            return out

    def series_count(self) -> int:
        with self._lock:
            row = self._conn.execute("SELECT COUNT(*) FROM series_meta").fetchone()
            return int(row[0]) if row else 0
