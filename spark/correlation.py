"""Cross-stream scam-campaign correlation using promoted Model Registry artifacts.

Loads the latest promoted ``market_anomaly`` and ``phishing_domain`` models from
:class:`spark.model_registry.ModelRegistry`, scores incoming market snapshots and
certificate domains, maps Binance symbols to crypto ecosystems, and correlates
simultaneous market spikes with suspicious certificate bursts within a sliding
time window to produce alerts formatted for ``crypto_scam_radar:anomaly_events``.
"""

from __future__ import annotations

import time
from typing import Any, Mapping, Sequence

import numpy as np
import pandas as pd

if __package__:
    from .domain_keywords import match_crypto_domain
    from .ml_market_anomaly import (
        MARKET_FEATURE_COLUMNS,
        MARKET_MODEL_NAME,
        build_market_features,
    )
    from .ml_phishing_domains import (
        PHISHING_FEATURE_COLUMNS,
        PHISHING_MODEL_NAME,
        extract_domain_features,
    )
    from .model_registry import ModelRegistry
else:
    from domain_keywords import match_crypto_domain
    from ml_market_anomaly import (
        MARKET_FEATURE_COLUMNS,
        MARKET_MODEL_NAME,
        build_market_features,
    )
    from ml_phishing_domains import (
        PHISHING_FEATURE_COLUMNS,
        PHISHING_MODEL_NAME,
        extract_domain_features,
    )
    from model_registry import ModelRegistry


QUOTE_SUFFIXES: tuple[str, ...] = (
    "USDT",
    "USDC",
    "FDUSD",
    "BUSD",
    "TUSD",
    "BTC",
    "ETH",
    "BNB",
    "EUR",
    "TRY",
    "BRL",
)

BASE_ASSET_TO_ECOSYSTEM: Mapping[str, str] = {
    "BTC": "bitcoin",
    "WBTC": "bitcoin",
    "ETH": "ethereum",
    "UNI": "ethereum",
    "ARB": "ethereum",
    "OP": "ethereum",
    "AAVE": "ethereum",
    "SOL": "solana",
    "RAY": "solana",
    "JUP": "solana",
    "BNB": "binance",
    "CAKE": "binance",
    "TWT": "binance",
    "ADA": "altcoins",
    "DOT": "altcoins",
    "DOGE": "altcoins",
    "XRP": "altcoins",
    "XMR": "altcoins",
    "LTC": "altcoins",
    "AVAX": "altcoins",
    "LINK": "altcoins",
    "SHIB": "altcoins",
    "TRX": "altcoins",
    "MATIC": "altcoins",
    "POL": "altcoins",
    "PEPE": "altcoins",
    "TON": "altcoins",
}


def symbol_to_ecosystem(symbol: str) -> str:
    """Map a canonical Binance symbol (e.g. ``SOLUSDT``) to its crypto ecosystem."""
    clean = str(symbol or "").strip().upper()
    base = clean
    for suffix in QUOTE_SUFFIXES:
        if clean.endswith(suffix) and len(clean) > len(suffix):
            base = clean[: -len(suffix)]
            break
    return BASE_ASSET_TO_ECOSYSTEM.get(base, "general_crypto")


def _classify_severity(
    market_score: float,
    cert_count: int,
    max_cert_prob: float,
) -> str:
    if cert_count >= 2 and max_cert_prob >= 0.8 and market_score >= 4.0:
        return "critical"
    if cert_count >= 1 and max_cert_prob >= 0.6:
        return "high"
    if market_score >= 5.0:
        return "medium"
    return "low"


class ScamCorrelationEngine:
    """Inference & cross-stream correlation engine backed by the Model Registry."""

    def __init__(
        self,
        market_model: Any,
        market_meta: Mapping[str, Any],
        phishing_model: Any,
        phishing_meta: Mapping[str, Any],
        window_ms: int = 15 * 60 * 1000,
        phishing_threshold: float | None = None,
    ) -> None:
        if window_ms < 1000:
            raise ValueError("window_ms must be at least 1000 ms")
        resolved_threshold = (
            float(phishing_threshold)
            if phishing_threshold is not None
            else float(phishing_meta.get("decision_threshold", 0.5))
        )
        if not 0.0 < resolved_threshold < 1.0:
            raise ValueError("phishing_threshold must be between 0 and 1")
        self.market_model = market_model
        self.market_meta = dict(market_meta)
        self.phishing_model = phishing_model
        self.phishing_meta = dict(phishing_meta)
        self.window_ms = int(window_ms)
        self.phishing_threshold = resolved_threshold

    @classmethod
    def from_registry(
        cls,
        registry: ModelRegistry,
        window_ms: int = 15 * 60 * 1000,
        phishing_threshold: float | None = None,
    ) -> "ScamCorrelationEngine":
        """Load the latest promoted market & phishing models from the Model Registry."""
        market_model, market_meta = registry.load_latest_model(MARKET_MODEL_NAME)
        phishing_model, phishing_meta = registry.load_latest_model(PHISHING_MODEL_NAME)
        return cls(
            market_model=market_model,
            market_meta=market_meta,
            phishing_model=phishing_model,
            phishing_meta=phishing_meta,
            window_ms=window_ms,
            phishing_threshold=phishing_threshold,
        )

    def score_market_batch(
        self, curated_market: pd.DataFrame, baselines: pd.DataFrame
    ) -> pd.DataFrame:
        """Score market rows using the promoted market anomaly detector."""
        feats = build_market_features(curated_market, baselines)
        if feats.empty:
            feats["anomaly_score"] = pd.Series(dtype=float)
            feats["is_market_anomaly"] = pd.Series(dtype=int)
            feats["ecosystem"] = pd.Series(dtype=str)
            return feats

        X = feats[list(MARKET_FEATURE_COLUMNS)].to_numpy(dtype=float)
        feats["anomaly_score"] = self.market_model.anomaly_score(X)
        feats["is_market_anomaly"] = self.market_model.predict(X)
        feats["ecosystem"] = feats["symbol"].map(symbol_to_ecosystem)
        return feats

    def score_cert_batch(self, cert_df: pd.DataFrame) -> pd.DataFrame:
        """Score certificate domains using the promoted phishing classifier."""
        df = cert_df.copy()
        if "is_valid" in df.columns:
            df = df[df["is_valid"].astype(bool)]
        df = df.dropna(subset=["domain"]).reset_index(drop=True)
        if df.empty:
            df["phishing_probability"] = pd.Series(dtype=float)
            df["is_suspicious_domain"] = pd.Series(dtype=int)
            df["matched_ecosystems"] = pd.Series(dtype=object)
            return df

        feat_df = extract_domain_features(df["domain"].astype(str))
        X = feat_df[list(PHISHING_FEATURE_COLUMNS)].to_numpy(dtype=float)
        probs = self.phishing_model.predict_proba(X)[:, 1]
        df["phishing_probability"] = probs
        df["is_suspicious_domain"] = (probs >= self.phishing_threshold).astype(int)

        if "matched_ecosystems" not in df.columns:
            df["matched_ecosystems"] = [
                match_crypto_domain(d)[2] for d in df["domain"].astype(str)
            ]
        return df

    def correlate(
        self,
        curated_market: pd.DataFrame,
        baselines: pd.DataFrame,
        cert_df: pd.DataFrame,
        detected_at_ms: int | None = None,
    ) -> list[dict[str, Any]]:
        """Correlate flagged market anomalies with suspicious domains in ``window_ms``."""
        scored_market = self.score_market_batch(curated_market, baselines)
        anomalous_market = scored_market[scored_market["is_market_anomaly"] == 1]
        if anomalous_market.empty:
            return []

        scored_certs = self.score_cert_batch(cert_df)
        suspicious_certs = scored_certs[scored_certs["is_suspicious_domain"] == 1]

        now_ms = int(detected_at_ms if detected_at_ms is not None else time.time() * 1000)
        market_ver = self.market_meta.get("version", "unknown")
        phishing_ver = self.phishing_meta.get("version", "unknown")
        model_tag = (
            f"{self.market_meta.get('algorithm', 'market')}:{market_ver}+"
            f"{self.phishing_meta.get('algorithm', 'phishing')}:{phishing_ver}"
        )

        alerts: list[dict[str, Any]] = []
        for row in anomalous_market.to_dict(orient="records"):
            symbol = str(row["symbol"])
            ecosystem = str(row["ecosystem"])
            event_ts = int(row.get("exchange_close_time_ms") or now_ms)

            matched_domains: list[str] = []
            max_cert_prob = 0.0

            if not suspicious_certs.empty and "event_timestamp_ms" in suspicious_certs.columns:
                in_win = suspicious_certs[
                    (suspicious_certs["event_timestamp_ms"] >= event_ts - self.window_ms)
                    & (suspicious_certs["event_timestamp_ms"] <= event_ts + self.window_ms)
                ]
                for crow in in_win.to_dict(orient="records"):
                    ecos = set(crow.get("matched_ecosystems") or [])
                    if ecosystem in ecos or "wallets" in ecos or "exchanges" in ecos:
                        dom = str(crow["domain"])
                        if dom not in matched_domains:
                            matched_domains.append(dom)
                        max_cert_prob = max(
                            max_cert_prob, float(crow["phishing_probability"])
                        )

            cert_count = len(matched_domains)
            market_score = float(row["anomaly_score"])
            anomaly_type = (
                "correlated_scam_campaign" if cert_count > 0 else "market_spike"
            )
            severity = _classify_severity(market_score, cert_count, max_cert_prob)
            combined_score = round(
                market_score + (cert_count * max_cert_prob * 2.0), 4
            )

            alerts.append(
                {
                    "symbol": symbol,
                    "detected_at_ms": now_ms,
                    "exchange_close_time_ms": event_ts,
                    "poll_id": row.get("poll_id"),
                    "anomaly_type": anomaly_type,
                    "severity": severity,
                    "anomaly_score": combined_score,
                    "price_return_zscore": round(
                        float(row["price_return_mod_zscore"]), 4
                    ),
                    "volume_rate_zscore": round(
                        float(row["volume_rate_mod_zscore"]), 4
                    ),
                    "trade_rate_zscore": round(
                        float(row["trade_rate_mod_zscore"]), 4
                    ),
                    "cert_spike_score": round(
                        float(cert_count * max_cert_prob), 4
                    ),
                    "model_name": model_tag,
                    "suspicious_domains": matched_domains[:20],
                    "details": (
                        f"ecosystem={ecosystem}, matched_domains={cert_count}, "
                        f"price_return_pct={row['price_return_percent']:.3f}"
                    ),
                }
            )

        return alerts
