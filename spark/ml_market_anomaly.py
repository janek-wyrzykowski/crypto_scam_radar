"""Market anomaly detection models and multi-scenario evaluation for Binance telemetry.

Compares three anomaly detectors trained on baseline-normalized Binance features:
  1. ``modified_zscore``  — interpretable robust statistical baseline (MAD).
  2. ``isolation_forest`` — unsupervised tree-based multivariate anomaly detector.
  3. ``pca_reconstruction`` — linear subspace reconstruction-error detector.
"""

from __future__ import annotations

import time
from typing import Any, Mapping, Sequence

import numpy as np
import pandas as pd
from sklearn.decomposition import PCA
from sklearn.ensemble import IsolationForest
from sklearn.metrics import (
    average_precision_score,
    precision_recall_fscore_support,
    roc_auc_score,
)
from sklearn.preprocessing import StandardScaler


MARKET_MODEL_NAME = "market_anomaly"
BATCH_REFERENCE_INTERVAL_SECONDS = 600.0
MIN_NORMALIZATION_INTERVAL_SECONDS = 1.0
MAX_NORMALIZATION_INTERVAL_SECONDS = 86400.0

# Explicit feature dictionary (name -> definition, unit, role) for documentation & metadata.
MARKET_FEATURE_DEFINITIONS: dict[str, dict[str, str]] = {
    "cadence_normalized_return_pct": {
        "formula": "price_return_percent * sqrt(600 / clip(snapshot_interval_seconds, 1, 86400))",
        "unit": "percent (600s-equiv)",
        "type": "float",
        "role": "independent",
        "description": (
            "Inter-snapshot price return volatility-normalized via sqrt(dt) to the "
            "600-second Batch reference horizon so 10s Speed events and 10m Batch "
            "snapshots share one comparable scale."
        ),
    },
    "abs_price_return_pct": {
        "formula": "|cadence_normalized_return_pct|",
        "unit": "percent (600s-equiv)",
        "type": "float",
        "role": "independent",
        "description": "Unsigned magnitude of cadence-normalized inter-snapshot price movement.",
    },
    "net_quote_volume_per_second": {
        "formula": "(quote_volume_t - quote_volume_{t-1}) / snapshot_interval_seconds",
        "unit": "quote_currency / s",
        "type": "float",
        "role": "independent",
        "description": "Net rate of change in rolling 24h quote volume.",
    },
    "net_trade_count_per_second": {
        "formula": "(trade_count_t - trade_count_{t-1}) / snapshot_interval_seconds",
        "unit": "trades / s",
        "type": "float",
        "role": "independent",
        "description": "Net rate of change in rolling 24h executed trade count.",
    },
    "price_return_mod_zscore": {
        "formula": "0.6745 * (cadence_normalized_return_pct - median_r) / max(mad_r, 0.05)",
        "unit": "robust_sigma",
        "type": "float",
        "role": "independent",
        "description": "Robust Modified Z-Score of cadence-normalized price return relative to per-symbol batch baseline.",
    },
    "volume_rate_mod_zscore": {
        "formula": "0.6745 * (net_quote_volume_per_second - median_v) / max(mad_v, 1.0)",
        "unit": "robust_sigma",
        "type": "float",
        "role": "independent",
        "description": "Robust Modified Z-Score of quote volume velocity relative to batch baseline.",
    },
    "trade_rate_mod_zscore": {
        "formula": "0.6745 * (net_trade_count_per_second - median_t) / max(mad_t, 0.1)",
        "unit": "robust_sigma",
        "type": "float",
        "role": "independent",
        "description": "Robust Modified Z-Score of trade velocity relative to batch baseline.",
    },
    "log_quote_volume_24h": {
        "formula": "ln(1 + max(quote_volume, 0))",
        "unit": "log(quote_currency)",
        "type": "float",
        "role": "independent",
        "description": "Log-scaled rolling 24h quote volume capturing asset liquidity tier.",
    },
}

MARKET_FEATURE_COLUMNS: tuple[str, ...] = tuple(MARKET_FEATURE_DEFINITIONS.keys())
MOD_Z_CONSTANT = 0.6745
ZSCORE_CLIP = 50.0


def _compute_cadence_scale(
    df: pd.DataFrame,
    reference_interval_seconds: float = BATCH_REFERENCE_INTERVAL_SECONDS,
) -> pd.Series:
    """Compute sqrt(ref_dt / dt) scaling factor to align Speed (10s) & Batch (600s) returns."""
    if "snapshot_interval_seconds" not in df.columns:
        return pd.Series(1.0, index=df.index, dtype=float)
    intervals = pd.to_numeric(df["snapshot_interval_seconds"], errors="coerce").fillna(
        reference_interval_seconds
    )
    clamped = intervals.clip(
        lower=MIN_NORMALIZATION_INTERVAL_SECONDS,
        upper=MAX_NORMALIZATION_INTERVAL_SECONDS,
    )
    return np.sqrt(float(reference_interval_seconds) / clamped)


def _compute_derived_market_features(
    merged: pd.DataFrame,
    reference_interval_seconds: float = BATCH_REFERENCE_INTERVAL_SECONDS,
) -> pd.DataFrame:
    """Compute cadence-normalized returns and robust Modified Z-Scores in-place."""
    cadence_scale = _compute_cadence_scale(
        merged, reference_interval_seconds=reference_interval_seconds
    )
    merged["cadence_normalized_return_pct"] = (
        merged["price_return_percent"] * cadence_scale
    )
    merged["abs_price_return_pct"] = merged["cadence_normalized_return_pct"].abs()
    merged["price_return_mod_zscore"] = (
        MOD_Z_CONSTANT
        * (
            merged["cadence_normalized_return_pct"]
            - merged["median_price_return_pct"]
        )
        / merged["mad_price_return_pct"].clip(lower=0.05)
    ).clip(-ZSCORE_CLIP, ZSCORE_CLIP)

    merged["volume_rate_mod_zscore"] = (
        MOD_Z_CONSTANT
        * (merged["net_quote_volume_per_second"] - merged["median_volume_rate"])
        / merged["mad_volume_rate"].clip(lower=1.0)
    ).clip(-ZSCORE_CLIP, ZSCORE_CLIP)

    merged["trade_rate_mod_zscore"] = (
        MOD_Z_CONSTANT
        * (merged["net_trade_count_per_second"] - merged["median_trade_rate"])
        / merged["mad_trade_rate"].clip(lower=0.1)
    ).clip(-ZSCORE_CLIP, ZSCORE_CLIP)

    merged["log_quote_volume_24h"] = np.log1p(
        merged["quote_volume"].clip(lower=0.0)
    )
    return merged


def build_market_features(
    curated_df: pd.DataFrame,
    baselines_df: pd.DataFrame,
    reference_interval_seconds: float = BATCH_REFERENCE_INTERVAL_SECONDS,
) -> pd.DataFrame:
    """Join curated market snapshots with per-symbol baselines and compute ML features."""
    required_market = {
        "symbol",
        "price_return_percent",
        "net_quote_volume_per_second",
        "net_trade_count_per_second",
        "quote_volume",
    }
    missing_m = required_market - set(curated_df.columns)
    if missing_m:
        raise ValueError(f"curated_df missing required columns: {sorted(missing_m)}")

    required_base = {
        "symbol",
        "median_price_return_pct",
        "mad_price_return_pct",
        "median_volume_rate",
        "mad_volume_rate",
        "median_trade_rate",
        "mad_trade_rate",
    }
    missing_b = required_base - set(baselines_df.columns)
    if missing_b:
        raise ValueError(f"baselines_df missing required columns: {sorted(missing_b)}")

    df = curated_df.copy()
    if "is_valid" in df.columns:
        df = df[df["is_valid"].astype(bool)]
    if "snapshot_comparison_status" in df.columns:
        df = df[df["snapshot_comparison_status"] == "compared"]
    df = df.dropna(
        subset=[
            "price_return_percent",
            "net_quote_volume_per_second",
            "net_trade_count_per_second",
            "quote_volume",
        ]
    )

    merged = df.merge(
        baselines_df[list(required_base)],
        on="symbol",
        how="inner",
    )
    return _compute_derived_market_features(
        merged, reference_interval_seconds=reference_interval_seconds
    )


class ModifiedZScoreDetector:
    """Statistical anomaly detector using composite robust Modified Z-Scores."""

    model_type = "modified_zscore"

    def __init__(
        self,
        feature_columns: Sequence[str] = MARKET_FEATURE_COLUMNS,
        threshold: float = 3.5,
    ) -> None:
        self.feature_columns = tuple(feature_columns)
        self.threshold = float(threshold)
        self._z_indices = [
            self.feature_columns.index(name)
            for name in (
                "price_return_mod_zscore",
                "volume_rate_mod_zscore",
                "trade_rate_mod_zscore",
            )
        ]

    def fit(self, X: np.ndarray) -> "ModifiedZScoreDetector":
        return self

    def anomaly_score(self, X: np.ndarray) -> np.ndarray:
        """Higher score means more anomalous (L2 norm + max of robust z-scores)."""
        z_vals = np.abs(np.asarray(X, dtype=float)[:, self._z_indices])
        l2 = np.sqrt(np.mean(z_vals**2, axis=1))
        peak = np.max(z_vals, axis=1)
        return 0.5 * l2 + 0.5 * peak

    def predict(self, X: np.ndarray) -> np.ndarray:
        return (self.anomaly_score(X) >= self.threshold).astype(int)


class IsolationForestDetector:
    """Standardized Isolation Forest wrapper with consistent high=anomalous scores."""

    model_type = "isolation_forest"

    def __init__(
        self,
        contamination: float = 0.02,
        n_estimators: int = 150,
        random_state: int = 42,
    ) -> None:
        self.contamination = float(contamination)
        self.n_estimators = int(n_estimators)
        self.random_state = int(random_state)
        self._scaler = StandardScaler()
        self._model = IsolationForest(
            n_estimators=self.n_estimators,
            contamination=self.contamination,
            random_state=self.random_state,
            n_jobs=2,
        )
        self.threshold: float = 0.0

    def fit(self, X: np.ndarray) -> "IsolationForestDetector":
        Xs = self._scaler.fit_transform(np.asarray(X, dtype=float))
        self._model.fit(Xs)
        # decision_function < 0 corresponds to predicted anomalies; negate so higher = more anomalous.
        self.threshold = 0.0
        return self

    def anomaly_score(self, X: np.ndarray) -> np.ndarray:
        Xs = self._scaler.transform(np.asarray(X, dtype=float))
        return -self._model.decision_function(Xs)

    def predict(self, X: np.ndarray) -> np.ndarray:
        return (self.anomaly_score(X) > self.threshold).astype(int)


class PCAReconstructionDetector:
    """Multivariate PCA reconstruction-error anomaly detector."""

    model_type = "pca_reconstruction"

    def __init__(
        self,
        n_components: int = 3,
        quantile_threshold: float = 0.98,
        random_state: int = 42,
    ) -> None:
        self.n_components = int(n_components)
        self.quantile_threshold = float(quantile_threshold)
        self.random_state = int(random_state)
        self._scaler = StandardScaler()
        self._pca = PCA(n_components=self.n_components, random_state=self.random_state)
        self.threshold: float = 0.0

    def fit(self, X: np.ndarray) -> "PCAReconstructionDetector":
        Xs = self._scaler.fit_transform(np.asarray(X, dtype=float))
        n_comp = min(self.n_components, Xs.shape[1], max(1, Xs.shape[0] - 1))
        self._pca = PCA(n_components=n_comp, random_state=self.random_state)
        self._pca.fit(Xs)
        train_errors = self._reconstruction_mse(Xs)
        self.threshold = float(np.quantile(train_errors, self.quantile_threshold))
        return self

    def _reconstruction_mse(self, Xs: np.ndarray) -> np.ndarray:
        projected = self._pca.transform(Xs)
        reconstructed = self._pca.inverse_transform(projected)
        return np.mean((Xs - reconstructed) ** 2, axis=1)

    def anomaly_score(self, X: np.ndarray) -> np.ndarray:
        Xs = self._scaler.transform(np.asarray(X, dtype=float))
        return self._reconstruction_mse(Xs)

    def predict(self, X: np.ndarray) -> np.ndarray:
        return (self.anomaly_score(X) > self.threshold).astype(int)


def inject_market_scenario(
    normal_df: pd.DataFrame,
    scenario: str,
    anomaly_fraction: float = 0.05,
    seed: int = 42,
) -> tuple[pd.DataFrame, np.ndarray]:
    """Inject realistic controlled crypto anomalies into raw telemetry & recompute features.

    Perturbs only raw Binance metrics (price return, quote volume velocity,
    trade velocity) scaled to each symbol's real baseline MAD, then recomputes
    all derived features and Modified Z-Scores through the exact production
    feature pipeline to avoid synthetic circularity.

    Supported scenarios:
      - ``sudden_pump``: +5% to +25% 600s-equiv return with strong volume/trade surges.
      - ``wash_trading_velocity``: modest +2% to +4.5% return with heavy trade bursts
        concentrated on lower-liquidity assets.
      - ``flash_crash``: sharp -6% to -20% drop with heavy volume/trade surge.
    """
    if scenario not in ("sudden_pump", "wash_trading_velocity", "flash_crash"):
        raise ValueError(f"Unsupported market scenario: {scenario!r}")

    rng = np.random.default_rng(seed)
    df = normal_df.reset_index(drop=True).copy()
    n = len(df)
    labels = np.zeros(n, dtype=int)
    n_anom = max(1, int(round(n * anomaly_fraction)))

    if scenario == "wash_trading_velocity":
        low_liq_idx = (
            df.nsmallest(max(n_anom * 3, n // 3), "log_quote_volume_24h")
            .index.to_numpy()
        )
        chosen = rng.choice(
            low_liq_idx, size=min(n_anom, len(low_liq_idx)), replace=False
        )
    else:
        chosen = rng.choice(n, size=min(n_anom, n), replace=False)

    labels[chosen] = 1
    k = len(chosen)

    cadence_scale = _compute_cadence_scale(df).loc[chosen].to_numpy(dtype=float)
    med_r = df.loc[chosen, "median_price_return_pct"].to_numpy(dtype=float)
    med_v = df.loc[chosen, "median_volume_rate"].to_numpy(dtype=float)
    mad_v = df.loc[chosen, "mad_volume_rate"].clip(lower=1.0).to_numpy(dtype=float)
    med_t = df.loc[chosen, "median_trade_rate"].to_numpy(dtype=float)
    mad_t = df.loc[chosen, "mad_trade_rate"].clip(lower=0.1).to_numpy(dtype=float)

    if scenario == "sudden_pump":
        target_ret_600s = med_r + rng.uniform(5.0, 25.0, size=k)
        vol_sigma = rng.uniform(8.0, 24.0, size=k)
        trade_sigma = rng.uniform(8.0, 24.0, size=k)
        df.loc[chosen, "price_return_percent"] = target_ret_600s / cadence_scale
        df.loc[chosen, "net_quote_volume_per_second"] = med_v + vol_sigma * mad_v
        df.loc[chosen, "net_trade_count_per_second"] = med_t + trade_sigma * mad_t
    elif scenario == "wash_trading_velocity":
        target_ret_600s = med_r + rng.uniform(2.0, 4.5, size=k)
        vol_sigma = rng.uniform(9.0, 22.0, size=k)
        trade_sigma = rng.uniform(12.0, 30.0, size=k)
        df.loc[chosen, "price_return_percent"] = target_ret_600s / cadence_scale
        df.loc[chosen, "net_quote_volume_per_second"] = med_v + vol_sigma * mad_v
        df.loc[chosen, "net_trade_count_per_second"] = med_t + trade_sigma * mad_t
    elif scenario == "flash_crash":
        target_ret_600s = med_r - rng.uniform(6.0, 20.0, size=k)
        vol_sigma = rng.uniform(8.0, 24.0, size=k)
        trade_sigma = rng.uniform(6.0, 20.0, size=k)
        df.loc[chosen, "price_return_percent"] = target_ret_600s / cadence_scale
        df.loc[chosen, "net_quote_volume_per_second"] = med_v + vol_sigma * mad_v
        df.loc[chosen, "net_trade_count_per_second"] = med_t + trade_sigma * mad_t

    df = _compute_derived_market_features(df)
    return df, labels


def _binary_metrics(
    y_true: np.ndarray, y_pred: np.ndarray, scores: np.ndarray
) -> dict[str, float]:
    precision, recall, f1, _ = precision_recall_fscore_support(
        y_true, y_pred, average="binary", zero_division=0
    )
    metrics = {
        "precision": round(float(precision), 4),
        "recall": round(float(recall), 4),
        "f1": round(float(f1), 4),
        "alert_rate": round(float(np.mean(y_pred)), 4),
    }
    if len(np.unique(y_true)) == 2:
        metrics["roc_auc"] = round(float(roc_auc_score(y_true, scores)), 4)
        metrics["pr_auc"] = round(float(average_precision_score(y_true, scores)), 4)
    return metrics


def evaluate_market_models(
    train_features: pd.DataFrame,
    test_features: pd.DataFrame,
    seed: int = 42,
    max_live_alert_rate: float = 0.05,
) -> dict[str, Any]:
    """Train M1/M2/M3 and evaluate across 3 injected scenarios + untouched live data.

    Selects the winning detector by highest mean F1 among models whose alert
    rate on untouched real HDFS snapshots stays at or below ``max_live_alert_rate``
    (falling back to overall best mean F1 if all models exceed the cap).
    """
    X_train = train_features[list(MARKET_FEATURE_COLUMNS)].to_numpy(dtype=float)
    X_test_live = test_features[list(MARKET_FEATURE_COLUMNS)].to_numpy(dtype=float)

    detectors = {
        "modified_zscore": ModifiedZScoreDetector(threshold=3.5),
        "isolation_forest": IsolationForestDetector(
            contamination=0.02, n_estimators=150, random_state=seed
        ),
        "pca_reconstruction": PCAReconstructionDetector(
            n_components=3, quantile_threshold=0.98, random_state=seed
        ),
    }

    trained_models: dict[str, Any] = {}
    train_times_ms: dict[str, float] = {}
    for name, det in detectors.items():
        t0 = time.perf_counter()
        det.fit(X_train)
        train_times_ms[name] = round((time.perf_counter() - t0) * 1000.0, 2)
        trained_models[name] = det

    scenario_results: dict[str, dict[str, dict[str, float]]] = {}
    for idx, scenario in enumerate(
        ("sudden_pump", "wash_trading_velocity", "flash_crash")
    ):
        scen_df, y_true = inject_market_scenario(
            test_features, scenario=scenario, anomaly_fraction=0.05, seed=seed + idx
        )
        X_scen = scen_df[list(MARKET_FEATURE_COLUMNS)].to_numpy(dtype=float)
        scenario_results[scenario] = {}
        for name, det in trained_models.items():
            t0 = time.perf_counter()
            scores = det.anomaly_score(X_scen)
            preds = det.predict(X_scen)
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            m = _binary_metrics(y_true, preds, scores)
            m["latency_ms_per_1k"] = round(
                elapsed_ms * 1000.0 / max(len(X_scen), 1), 3
            )
            scenario_results[scenario][name] = m

    # Scenario D: Untouched live test data — alert-rate stability & inter-model Jaccard.
    live_preds: dict[str, np.ndarray] = {}
    live_scores: dict[str, np.ndarray] = {}
    live_summary: dict[str, dict[str, Any]] = {}
    for name, det in trained_models.items():
        t0 = time.perf_counter()
        scores = det.anomaly_score(X_test_live)
        preds = det.predict(X_test_live)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        live_preds[name] = preds
        live_scores[name] = scores
        live_summary[name] = {
            "alert_count": int(np.sum(preds)),
            "alert_rate": round(float(np.mean(preds)), 4),
            "latency_ms_per_1k": round(
                elapsed_ms * 1000.0 / max(len(X_test_live), 1), 3
            ),
            "train_time_ms": train_times_ms[name],
        }

    # Pairwise Jaccard overlap on untouched test set
    names = list(trained_models.keys())
    jaccard: dict[str, float] = {}
    for i in range(len(names)):
        for j in range(i + 1, len(names)):
            a, b = live_preds[names[i]].astype(bool), live_preds[names[j]].astype(bool)
            union = int(np.sum(a | b))
            inter = int(np.sum(a & b))
            jaccard[f"{names[i]}_vs_{names[j]}"] = (
                round(inter / union, 4) if union > 0 else 1.0
            )

    # Select best model by mean F1 subject to untouched-live alert-rate guardrail.
    mean_f1 = {
        name: round(
            float(
                np.mean(
                    [scenario_results[s][name]["f1"] for s in scenario_results]
                )
            ),
            4,
        )
        for name in trained_models
    }
    eligible_models = [
        name
        for name in trained_models
        if live_summary[name]["alert_rate"] <= max_live_alert_rate
    ]
    if eligible_models:
        best_model_name = max(eligible_models, key=lambda n: mean_f1[n])
        selection_reason = (
            f"highest_mean_f1_within_live_alert_cap_{max_live_alert_rate:.2f}"
        )
    else:
        best_model_name = max(mean_f1, key=mean_f1.get)
        selection_reason = "fallback_highest_mean_f1_all_exceeded_live_alert_cap"

    top_live_events: list[dict[str, Any]] = []
    if len(test_features) > 0:
        ranked = test_features.copy()
        ranked["anomaly_score"] = live_scores[best_model_name]
        cols = [
            c
            for c in (
                "symbol",
                "exchange_close_time_ms",
                "price_return_percent",
                "cadence_normalized_return_pct",
                "price_return_mod_zscore",
                "volume_rate_mod_zscore",
                "trade_rate_mod_zscore",
                "anomaly_score",
            )
            if c in ranked.columns
        ]
        top_live_events = (
            ranked.nlargest(5, "anomaly_score")[cols].to_dict(orient="records")
        )

    return {
        "best_model_name": best_model_name,
        "best_model": trained_models[best_model_name],
        "mean_f1_by_model": mean_f1,
        "selection_policy": {
            "max_live_alert_rate": float(max_live_alert_rate),
            "eligible_models": eligible_models,
            "selection_reason": selection_reason,
        },
        "scenarios": scenario_results,
        "untouched_live": {
            "rows": int(len(test_features)),
            "models": live_summary,
            "pairwise_jaccard": jaccard,
            "top_flagged_events": top_live_events,
        },
        "feature_columns": list(MARKET_FEATURE_COLUMNS),
        "feature_definitions": MARKET_FEATURE_DEFINITIONS,
        "train_rows": int(len(train_features)),
        "test_rows": int(len(test_features)),
    }
