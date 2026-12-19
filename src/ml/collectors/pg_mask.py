"""Anti-poisoning training mask & topology-change reader from Engine PostgreSQL.

Security & reliability guarantees:
- Connects via separate keyword parameters (``host``, ``port``, ``dbname``, ``user``, ``password``)
  when configured from environment variables so passwords containing ``@``, ``/``, ``?``, or ``#``
  cannot break URL parsing or inject libpq connection options.
- Enforces session-level ``statement_timeout=5000`` (5s) and ``default_transaction_read_only=on``.
- Never logs raw exception messages or connection strings (preventing secret leakage into Alloy/Loki).
- Also reads ``dag_snapshots`` so ``moni-ml`` knows when the operator modified ``inventory.yml``
  (e.g. added or removed a service) and resets pre-change baselines instead of false-alarming.
"""

from __future__ import annotations

from dataclasses import dataclass
import logging
import os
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


@dataclass(frozen=True)
class PgContextSnapshot:
    dirty_windows: list[tuple[float, float]]
    topology_changed_at: float  # 0.0 when only the initial DAG snapshot exists


class PgMaskReader:
    """Fetches dirty intervals and topology change timestamps from PostgreSQL, caching on error."""

    def __init__(
        self,
        dsn: str = "",
        *,
        host: str = "",
        port: int = 5432,
        dbname: str = "",
        user: str = "",
        password: str = "",
    ):
        self._dsn = dsn.strip()
        self._host = host.strip()
        self._port = int(port)
        self._dbname = dbname.strip()
        self._user = user.strip()
        self._password = password
        self._cached_windows: list[tuple[float, float]] = []
        self._cached_topo_ts: float = 0.0
        # Fail-closed signal for the trainer: False whenever the latest read failed, so
        # moni-ml never refits on history whose test/outage windows it could not mask.
        self.last_ok: bool = not self._is_configured()

    @classmethod
    def from_env(cls) -> "PgMaskReader":
        host = os.environ.get("MONI_ML_PG_HOST", "").strip()
        if host:
            return cls(
                host=host,
                port=int(os.environ.get("MONI_ML_PG_PORT", "5432")),
                dbname=os.environ.get("MONI_ML_PG_DB", "moni_history"),
                user=os.environ.get("MONI_ML_PG_USER", "grafana_ro"),
                password=os.environ.get("MONI_ML_PG_PASSWORD", ""),
            )
        return cls(dsn=os.environ.get("MONI_ML_PG_DSN", ""))

    def _is_configured(self) -> bool:
        return bool(self._host and self._dbname and self._user) or bool(self._dsn)

    def _connect(self):
        import psycopg

        ro_opts = "-c statement_timeout=5000 -c default_transaction_read_only=on"
        if self._host:
            return psycopg.connect(
                host=self._host,
                port=self._port,
                dbname=self._dbname,
                user=self._user,
                password=self._password,
                connect_timeout=5,
                options=ro_opts,
            )
        return psycopg.connect(self._dsn, connect_timeout=5, options=ro_opts)

    def fetch_context(self, since_epoch: float) -> PgContextSnapshot:
        if not self._is_configured():
            return PgContextSnapshot(list(self._cached_windows), self._cached_topo_ts)
        try:
            raw: list[tuple[float, float]] = []
            topo_ts = 0.0
            with self._connect() as conn:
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

                    # 2. Confirmed infrastructure outages (exclude anomaly:* cards)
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

                    # 3. Planned topology updates (new/removed services in inventory.yml -> new dag_version)
                    cur.execute(
                        """
                        SELECT COUNT(*), COALESCE(EXTRACT(EPOCH FROM MAX(created_at)), 0)
                        FROM dag_snapshots
                        """
                    )
                    row = cur.fetchone()
                    if row and int(row[0]) > 1:
                        topo_ts = float(row[1])

            self._cached_windows = merge_windows(raw)
            self._cached_topo_ts = topo_ts
            self.last_ok = True
        except Exception as exc:
            self.last_ok = False
            sqlstate = getattr(exc, "sqlstate", None) or "connection_error"
            log.warning(
                "không đọc được PostgreSQL (%s, code=%s), giữ cache cũ (%d khoảng)",
                type(exc).__name__,
                sqlstate,
                len(self._cached_windows),
            )
        return PgContextSnapshot(list(self._cached_windows), self._cached_topo_ts)

    def fetch_dirty_windows(self, since_epoch: float) -> list[tuple[float, float]]:
        return self.fetch_context(since_epoch).dirty_windows
