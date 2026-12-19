"""Anti-poisoning training mask reader from Engine PostgreSQL (``test_window_ranges`` & ``incidents``).

Connects using the read-only ``grafana_ro`` role on VM1 so ``moni-ml`` can never mutate
incident history while reliably excluding ``demo.sh`` fault-injection intervals and active
outages from model ``.fit()`` cycles.
"""

from __future__ import annotations

import logging
from typing import Sequence
import numpy as np

from eval.nab import merge_windows

log = logging.getLogger("moni_ml.pg_mask")


def build_clean_mask(timestamps: np.ndarray, dirty_windows: Sequence[tuple[float, float]]) -> np.ndarray:
    """Return boolean mask ``True`` where ``timestamps`` fall outside all ``dirty_windows``."""
    ts = np.asarray(timestamps, dtype=np.float64)
    mask = np.ones(len(ts), dtype=bool)
    for lo, hi in dirty_windows:
        if hi >= lo:
            mask &= ~((ts >= lo) & (ts <= hi))
    return mask


class PgMaskReader:
    """Fetches dirty intervals ``[(lo_epoch, hi_epoch), ...]`` from PostgreSQL, caching on error."""

    def __init__(self, dsn: str = ""):
        self.dsn = dsn.strip()
        self._cached: list[tuple[float, float]] = []

    def fetch_dirty_windows(self, since_epoch: float) -> list[tuple[float, float]]:
        if not self.dsn:
            return list(self._cached)
        try:
            import psycopg

            raw: list[tuple[float, float]] = []
            with psycopg.connect(self.dsn, connect_timeout=5) as conn:
                with conn.cursor() as cur:
                    # 1. Fault-injection test windows written by demo.sh
                    cur.execute(
                        """
                        SELECT EXTRACT(EPOCH FROM lo), EXTRACT(EPOCH FROM hi)
                        FROM test_window_ranges
                        WHERE hi >= to_timestamp(%s)
                        """,
                        (float(since_epoch),),
                    )
                    for lo, hi in cur.fetchall():
                        raw.append((float(lo), float(hi)))

                    # 2. Confirmed infrastructure outages (exclude anomaly:* cards so subtle drift stays inspectable)
                    cur.execute(
                        """
                        SELECT EXTRACT(EPOCH FROM (t0 - INTERVAL '30 seconds')),
                               EXTRACT(EPOCH FROM (COALESCE(resolved_at, NOW()) + INTERVAL '300 seconds'))
                        FROM incidents
                        WHERE root_cause NOT LIKE 'anomaly:%%'
                          AND COALESCE(resolved_at, NOW()) >= to_timestamp(%s)
                        """,
                        (float(since_epoch),),
                    )
                    for lo, hi in cur.fetchall():
                        raw.append((float(lo), float(hi)))

            self._cached = merge_windows(raw)
        except Exception as exc:
            log.warning("không đọc được test_window_ranges từ PostgreSQL, giữ cache cũ (%d khoảng): %s",
                        len(self._cached), exc)
        return list(self._cached)
