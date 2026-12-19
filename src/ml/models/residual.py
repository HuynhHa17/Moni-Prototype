"""Contextual first-order residual anomaly detector (GPU thermal/power, HTTP latency vs load).

Models causal first-order dynamics between a load covariate ``u(t)`` (e.g. GPU utilization
or request/transaction rate) and a physical/system response ``y(t)`` (e.g. GPU temperature,
power draw, or probe latency):

    u_ema(t) = u_ema(t-1) + (1 - exp(-dt / tau)) * (u(t) - u_ema(t-1))
    y_hat(t) = alpha + beta * u_ema(t)
    z_res(t) = (y(t) - y_hat(t)) / max(1.4826 * MAD(r_train), sigma_floor)

``tau`` is learned automatically over a candidate grid via Huber IRLS on clean history
(no hardcoded simulator constants).
"""

from __future__ import annotations

from dataclasses import dataclass
import math
from typing import Sequence
import numpy as np

from models.baseline import apply_for_duration


def causal_ema(timestamps: np.ndarray, values: np.ndarray, tau_s: float) -> np.ndarray:
    """First-order exponential moving average with irregular timestamp spacing."""
    ts = np.asarray(timestamps, dtype=np.float64)
    xs = np.asarray(values, dtype=np.float64)
    n = len(ts)
    if n == 0:
        return np.empty(0, dtype=np.float64)
    if tau_s <= 0.0:
        return xs.copy()
    out = np.empty(n, dtype=np.float64)
    state = float(xs[0]) if math.isfinite(float(xs[0])) else 0.0
    out[0] = state
    for i in range(1, n):
        x = float(xs[i])
        dt = max(0.0, float(ts[i] - ts[i - 1]))
        if math.isfinite(x):
            alpha = 1.0 - math.exp(-dt / tau_s)
            state += alpha * (x - state)
        out[i] = state
    return out


def huber_linear_fit(
    X: np.ndarray,
    y: np.ndarray,
    ridge_penalties: np.ndarray | None = None,
    delta: float = 1.345,
    max_iter: int = 20,
) -> tuple[np.ndarray, float]:
    """Fit ``y ~ X @ w`` via Iteratively Reweighted Least Squares (Huber loss) + L2 penalty.

    Returns ``(weights, robust_sigma_mad)``. Resilient to unmasked transient spikes.
    """
    d = X.shape[1]
    reg = np.zeros(d, dtype=np.float64) if ridge_penalties is None else np.asarray(ridge_penalties, dtype=np.float64)
    reg_mat = np.diag(reg)

    # Initial OLS/Ridge solve
    lhs = X.T @ X + reg_mat
    rhs = X.T @ y
    w = np.linalg.solve(lhs + 1e-9 * np.eye(d), rhs)

    for _ in range(max_iter):
        res = y - X @ w
        med = float(np.median(res))
        mad = float(np.median(np.abs(res - med)))
        scale = max(1.4826 * mad, 1e-4)
        abs_u = np.abs(res) / scale
        weights = np.where(abs_u <= delta, 1.0, delta / np.maximum(abs_u, 1e-9))
        Xw = X * weights[:, None]
        w_new = np.linalg.solve(Xw.T @ X + reg_mat + 1e-9 * np.eye(d), Xw.T @ y)
        if float(np.max(np.abs(w_new - w))) < 1e-6:
            w = w_new
            break
        w = w_new

    final_res = y - X @ w
    med = float(np.median(final_res))
    mad = float(np.median(np.abs(final_res - med)))
    return w, 1.4826 * mad


@dataclass(frozen=True)
class ResidualConfig:
    tau_candidates_s: tuple[float, ...] = (0.0, 30.0, 60.0, 120.0, 180.0, 300.0)
    min_train_samples: int = 60          # >= 1h at 1m step before model_ready = 1
    sigma_floor: float = 1.5             # minimum noise scale (e.g. 1.5 degC for GPU temp)
    z_threshold: float = 4.0
    min_abs_residual: float = 6.0        # minimum physical deviation (e.g. +6 degC above expected)
    for_duration_s: float = 30.0         # 2 scrapes at 15s
    upper_only: bool = True              # True: only positive excursions (overheat / high latency)


@dataclass(frozen=True)
class ResidualScore:
    ready: bool
    expected: float
    upper_band: float
    residual: float
    zscore: float
    tau_s: float


class FirstOrderResidualModel:
    """Contextual residual detector with automatic inertia identification."""

    def __init__(self, config: ResidualConfig | None = None):
        self.cfg = config or ResidualConfig()
        self.ready: bool = False
        self.alpha: float = 0.0
        self.beta: float = 0.0
        self.tau_s: float = 0.0
        self.sigma: float = self.cfg.sigma_floor

    def fit(
        self,
        timestamps: Sequence[float],
        covariate: Sequence[float],
        target: Sequence[float],
        clean_mask: Sequence[bool] | None = None,
    ) -> bool:
        """Fit (tau, alpha, beta, sigma) on clean history. Note: EMA runs over the full
        timeline before applying ``clean_mask`` so thermal inertia continuity is preserved."""
        ts = np.asarray(timestamps, dtype=np.float64)
        us = np.asarray(covariate, dtype=np.float64)
        ys = np.asarray(target, dtype=np.float64)
        if len(ts) != len(us) or len(ts) != len(ys) or len(ts) < self.cfg.min_train_samples:
            self.ready = False
            return False

        valid = np.isfinite(ts) & np.isfinite(us) & np.isfinite(ys)
        if clean_mask is not None:
            valid = valid & np.asarray(clean_mask, dtype=bool)

        if int(np.sum(valid)) < self.cfg.min_train_samples:
            self.ready = False
            return False

        best_loss = math.inf
        best_params: tuple[float, float, float, float] | None = None

        for tau in self.cfg.tau_candidates_s:
            u_ema = causal_ema(ts, us, tau)
            X = np.column_stack([np.ones(int(np.sum(valid))), u_ema[valid]])
            yv = ys[valid]
            w, mad_sigma = huber_linear_fit(X, yv, ridge_penalties=np.array([0.0, 1e-4]))
            pred = X @ w
            med_ae = float(np.median(np.abs(yv - pred)))
            if med_ae < best_loss:
                best_loss = med_ae
                best_params = (tau, float(w[0]), float(w[1]), max(mad_sigma, self.cfg.sigma_floor))

        if best_params is None:
            self.ready = False
            return False

        self.tau_s, self.alpha, self.beta, self.sigma = best_params
        self.ready = True
        return True

    def score_series(
        self,
        timestamps: Sequence[float],
        covariate: Sequence[float],
        target: Sequence[float],
    ) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
        """Return ``(expected, upper_band, zscores, firing_bool)`` over a timeline."""
        ts = np.asarray(timestamps, dtype=np.float64)
        us = np.asarray(covariate, dtype=np.float64)
        ys = np.asarray(target, dtype=np.float64)
        n = len(ts)
        if not self.ready or n == 0:
            nan_arr = np.full(n, np.nan, dtype=np.float64)
            return nan_arr, nan_arr.copy(), nan_arr.copy(), np.zeros(n, dtype=bool)

        u_ema = causal_ema(ts, us, self.tau_s)
        expected = self.alpha + self.beta * u_ema
        band_half = max(self.cfg.z_threshold * self.sigma, self.cfg.min_abs_residual)
        upper_band = expected + band_half
        residual = ys - expected
        zscores = residual / self.sigma

        if self.cfg.upper_only:
            cond = (zscores > self.cfg.z_threshold) & (residual > self.cfg.min_abs_residual)
        else:
            cond = (np.abs(zscores) > self.cfg.z_threshold) & (np.abs(residual) > self.cfg.min_abs_residual)
        cond = cond & np.isfinite(ys) & np.isfinite(us)
        firing = apply_for_duration(ts, cond, self.cfg.for_duration_s)
        return expected, upper_band, zscores, firing

    def score_latest(
        self,
        timestamps: Sequence[float],
        covariate: Sequence[float],
        target: Sequence[float],
    ) -> ResidualScore:
        """Score the latest sample using recent history for causal EMA state."""
        if not self.ready or len(timestamps) == 0:
            return ResidualScore(False, math.nan, math.nan, math.nan, math.nan, self.tau_s)
        expected, upper, zscores, _ = self.score_series(timestamps, covariate, target)
        res = float(target[-1]) - float(expected[-1])
        return ResidualScore(
            ready=True,
            expected=float(expected[-1]),
            upper_band=float(upper[-1]),
            residual=res,
            zscore=float(zscores[-1]),
            tau_s=self.tau_s,
        )
