import tempfile
import unittest

import numpy as np
import pandas as pd

from spark.correlation import ScamCorrelationEngine, symbol_to_ecosystem
from spark.evaluate_models import format_evaluation_markdown
from spark.ml_market_anomaly import (
    MARKET_FEATURE_COLUMNS,
    MARKET_MODEL_NAME,
    build_market_features,
    evaluate_market_models,
)
from spark.ml_phishing_domains import (
    PHISHING_FEATURE_COLUMNS,
    PHISHING_MODEL_NAME,
    calibrate_decision_threshold,
    evaluate_phishing_models,
    extract_single_domain_features,
)
from spark.model_registry import HotReloadingModelHandle, ModelRegistry


def _synthetic_market_and_baselines(n_rows: int = 400, seed: int = 42):
    rng = np.random.default_rng(seed)
    symbols = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT"]
    rows = []
    base_ts = 1796000000000
    for i in range(n_rows):
        sym = symbols[i % len(symbols)]
        rows.append(
            {
                "symbol": sym,
                "is_valid": True,
                "snapshot_comparison_status": "compared",
                "exchange_close_time_ms": base_ts + i * 600_000,
                "poll_id": f"poll-{i}",
                "price_return_percent": float(rng.normal(0.0, 0.35)),
                "net_quote_volume_per_second": float(rng.normal(1200.0, 150.0)),
                "net_trade_count_per_second": float(rng.normal(15.0, 2.5)),
                "quote_volume": float(rng.uniform(5_000_000, 50_000_000)),
            }
        )
    curated = pd.DataFrame(rows)
    baselines = pd.DataFrame(
        [
            {
                "symbol": sym,
                "median_price_return_pct": 0.0,
                "mad_price_return_pct": 0.25,
                "median_volume_rate": 1200.0,
                "mad_volume_rate": 100.0,
                "median_trade_rate": 15.0,
                "mad_trade_rate": 1.8,
            }
            for sym in symbols
        ]
    )
    return curated, baselines


class ModelRegistryTest(unittest.TestCase):
    def test_saves_promotes_lists_and_loads_latest_version(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            reg = ModelRegistry(base_uri=tmpdir)
            reg.save_model(
                "demo_model",
                {"weights": [1.0, 2.0]},
                metadata={"algorithm": "v1_algo"},
                version="v1",
                promote=True,
            )
            reg.save_model(
                "demo_model",
                {"weights": [3.0, 4.0]},
                metadata={"algorithm": "v2_algo"},
                version="v2",
                promote=True,
            )

            self.assertEqual(reg.list_versions("demo_model"), ["v1", "v2"])
            model, meta = reg.load_latest_model("demo_model")
            self.assertEqual(model, {"weights": [3.0, 4.0]})
            self.assertEqual(meta["version"], "v2")
            self.assertEqual(meta["algorithm"], "v2_algo")

    def test_raises_file_not_found_for_unregistered_model(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            reg = ModelRegistry(base_uri=tmpdir)
            with self.assertRaises(FileNotFoundError):
                reg.load_latest_model("missing_model")

    def test_promotion_quality_gate_rejects_degraded_model_and_allows_force(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            reg = ModelRegistry(base_uri=tmpdir)
            m1 = reg.save_model(
                "gated_model",
                {"v": 1},
                metadata={"metrics": {"mean_f1": 0.88}},
                version="v1",
                metric_key="mean_f1",
                min_score=0.70,
                require_improvement=True,
            )
            self.assertTrue(m1["promoted"])

            # Lower metric than v1 -> archived under v2, but NOT promoted to latest
            m2 = reg.save_model(
                "gated_model",
                {"v": 2},
                metadata={"metrics": {"mean_f1": 0.72}},
                version="v2",
                metric_key="mean_f1",
                min_score=0.70,
                require_improvement=True,
            )
            self.assertFalse(m2["promoted"])
            self.assertIn("rejected_regression", m2["promotion_reason"])
            self.assertEqual(reg.list_versions("gated_model"), ["v1", "v2"])
            loaded_obj, loaded_meta = reg.load_latest_model("gated_model")
            self.assertEqual(loaded_obj, {"v": 1})
            self.assertEqual(loaded_meta["version"], "v1")

            # Below min_score -> rejected
            m3 = reg.save_model(
                "gated_model",
                {"v": 3},
                metadata={"metrics": {"mean_f1": 0.55}},
                version="v3",
                metric_key="mean_f1",
                min_score=0.70,
            )
            self.assertFalse(m3["promoted"])
            self.assertIn("rejected_below_min_score", m3["promotion_reason"])

            # Force override promotes v4 even if lower
            m4 = reg.save_model(
                "gated_model",
                {"v": 4},
                metadata={"metrics": {"mean_f1": 0.60}},
                version="v4",
                metric_key="mean_f1",
                min_score=0.70,
                require_improvement=True,
                force=True,
            )
            self.assertTrue(m4["promoted"])
            self.assertEqual(m4["promotion_reason"], "forced_promotion")
            loaded_obj, loaded_meta = reg.load_latest_model("gated_model")
            self.assertEqual(loaded_obj, {"v": 4})
            self.assertEqual(loaded_meta["version"], "v4")

    def test_hot_reloading_handle_swaps_model_after_refresh_interval(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            reg = ModelRegistry(base_uri=tmpdir)
            reg.save_model("live_model", {"v": 1}, metadata={"algo": "a"}, version="v1")

            now = [100.0]
            handle = HotReloadingModelHandle(
                registry=reg,
                model_name="live_model",
                refresh_interval_seconds=60.0,
                clock=lambda: now[0],
            )
            obj, meta = handle.get()
            self.assertEqual(obj, {"v": 1})
            self.assertEqual(handle.reload_count, 0)

            # Batch promotes v2 while Speed Layer is running
            reg.save_model("live_model", {"v": 2}, metadata={"algo": "b"}, version="v2")

            # Before 60s elapse -> stays on cached v1 without hitting registry
            now[0] = 130.0
            obj, meta = handle.get()
            self.assertEqual(obj, {"v": 1})
            self.assertEqual(handle.reload_count, 0)

            # Once >= 60s elapse -> hot-reloads v2 seamlessly
            now[0] = 161.0
            obj, meta = handle.get()
            self.assertEqual(obj, {"v": 2})
            self.assertEqual(meta["version"], "v2")
            self.assertEqual(handle.reload_count, 1)


class MarketAnomalyPipelineTest(unittest.TestCase):
    def test_builds_features_and_evaluates_all_scenarios(self):
        curated, baselines = _synthetic_market_and_baselines(n_rows=360, seed=7)
        feats = build_market_features(curated, baselines)
        for col in MARKET_FEATURE_COLUMNS:
            self.assertIn(col, feats.columns)

        train_df = feats.iloc[:240].copy()
        test_df = feats.iloc[240:].copy()
        report = evaluate_market_models(train_df, test_df, seed=7)

        self.assertIn(
            report["best_model_name"],
            ("modified_zscore", "isolation_forest", "pca_reconstruction"),
        )
        for scen in ("sudden_pump", "wash_trading_velocity", "flash_crash"):
            self.assertIn(scen, report["scenarios"])
            best_metrics = report["scenarios"][scen][report["best_model_name"]]
            self.assertGreater(best_metrics["roc_auc"], 0.85)
            self.assertGreater(best_metrics["f1"], 0.5)

        self.assertEqual(report["untouched_live"]["rows"], len(test_df))
        self.assertIn("selection_policy", report)
        self.assertLessEqual(
            report["selection_policy"]["max_live_alert_rate"], 0.05
        )
        md = format_evaluation_markdown({"market": report})
        self.assertIn("Market Anomaly Detection", md)

    def test_cadence_normalization_aligns_10s_speed_with_600s_batch(self):
        _, baselines = _synthetic_market_and_baselines(n_rows=4, seed=1)
        two_cadences = pd.DataFrame(
            [
                {
                    "symbol": "BTCUSDT",
                    "is_valid": True,
                    "snapshot_comparison_status": "compared",
                    "snapshot_interval_seconds": 600.0,
                    "price_return_percent": 1.0,
                    "net_quote_volume_per_second": 1200.0,
                    "net_trade_count_per_second": 15.0,
                    "quote_volume": 20_000_000.0,
                },
                {
                    "symbol": "BTCUSDT",
                    "is_valid": True,
                    "snapshot_comparison_status": "compared",
                    "snapshot_interval_seconds": 10.0,
                    "price_return_percent": 1.0,
                    "net_quote_volume_per_second": 1200.0,
                    "net_trade_count_per_second": 15.0,
                    "quote_volume": 20_000_000.0,
                },
            ]
        )
        feats = build_market_features(two_cadences, baselines)
        batch_row = feats.iloc[0]
        speed_row = feats.iloc[1]
        self.assertAlmostEqual(batch_row["cadence_normalized_return_pct"], 1.0, places=5)
        self.assertAlmostEqual(
            speed_row["cadence_normalized_return_pct"], np.sqrt(60.0), places=5
        )
        self.assertGreater(
            speed_row["price_return_mod_zscore"],
            batch_row["price_return_mod_zscore"] * 5.0,
        )


class PhishingDomainPipelineTest(unittest.TestCase):
    def test_extracts_brand_similarity_and_exempts_official_domains(self):
        official = extract_single_domain_features("api.binance.com")
        phish = extract_single_domain_features("binancc-airdrop-claim24.xyz")

        self.assertEqual(official["max_brand_similarity"], 0.0)
        self.assertEqual(official["is_suspicious_tld"], 0)

        self.assertGreaterEqual(phish["max_brand_similarity"], 0.8)
        self.assertEqual(phish["is_suspicious_tld"], 1)
        self.assertGreaterEqual(phish["scam_lure_keyword_count"], 2)
        self.assertGreater(phish["shannon_entropy"], 2.5)
        self.assertEqual(set(phish.keys()), set(PHISHING_FEATURE_COLUMNS))

    def test_evaluates_all_phishing_scenarios_and_live_scoring(self):
        live_sample = pd.DataFrame(
            {
                "domain": [
                    "binance-airdrop-claim.xyz",
                    "api.binance.com",
                    "ww1.cryptotelle.com",
                ]
            }
        )
        report = evaluate_phishing_models(live_domains_df=live_sample, seed=11)

        for scen in (
            "balanced_50_50",
            "imbalanced_5pct_phishing",
            "brand_holdout_unseen",
            "standard_tld_adversarial",
        ):
            self.assertIn(scen, report["scenarios"])
            best_m = report["scenarios"][scen][report["best_model_name"]]
            self.assertGreater(best_m["roc_auc"], 0.85)

        self.assertEqual(report["live_hdfs_scoring"]["scored_rows"], 3)
        self.assertGreaterEqual(report["decision_threshold"], 0.05)
        self.assertLessEqual(report["decision_threshold"], 0.95)
        self.assertIn(report["best_model_name"], report["thresholds_by_model"])
        md = format_evaluation_markdown({"phishing": report})
        self.assertIn("Phishing / Typosquatting Domain Classification", md)

    def test_calibrate_decision_threshold_enforces_max_fpr(self):
        # Benign probabilities up to 0.62, phishing from 0.70..0.95
        y_true = np.array([0] * 50 + [1] * 50)
        probs = np.concatenate(
            [np.linspace(0.05, 0.62, 50), np.linspace(0.70, 0.95, 50)]
        )
        thr = calibrate_decision_threshold(y_true, probs, max_fpr=0.02)
        self.assertGreaterEqual(thr, 0.62)
        self.assertLessEqual(thr, 0.70)


class EndToEndRegistryAndCorrelationTest(unittest.TestCase):
    def test_symbol_to_ecosystem_mapping(self):
        self.assertEqual(symbol_to_ecosystem("BTCUSDT"), "bitcoin")
        self.assertEqual(symbol_to_ecosystem("ETHBTC"), "ethereum")
        self.assertEqual(symbol_to_ecosystem("SOLUSDT"), "solana")
        self.assertEqual(symbol_to_ecosystem("BNBUSDT"), "binance")
        self.assertEqual(symbol_to_ecosystem("ADAUSDT"), "altcoins")

    def test_batch_to_registry_to_correlation_handoff_generates_scam_alert(self):
        curated, baselines = _synthetic_market_and_baselines(n_rows=320, seed=13)
        feats = build_market_features(curated, baselines)
        m_eval = evaluate_market_models(feats.iloc[:240], feats.iloc[240:], seed=13)
        p_eval = evaluate_phishing_models(seed=13)

        with tempfile.TemporaryDirectory() as tmpdir:
            registry = ModelRegistry(base_uri=tmpdir)
            registry.save_model(
                MARKET_MODEL_NAME,
                m_eval["best_model"],
                metadata={"algorithm": m_eval["best_model_name"]},
                version="v1",
            )
            registry.save_model(
                PHISHING_MODEL_NAME,
                p_eval["best_model"],
                metadata={
                    "algorithm": p_eval["best_model_name"],
                    "decision_threshold": p_eval["decision_threshold"],
                },
                version="v1",
            )

            # Speed/correlation layer loads promoted models + calibrated threshold from Model Registry
            engine = ScamCorrelationEngine.from_registry(registry, window_ms=900_000)
            self.assertAlmostEqual(
                engine.phishing_threshold, p_eval["decision_threshold"], places=6
            )

            event_ts = 1796800000000
            spike_market = pd.DataFrame(
                [
                    {
                        "symbol": "SOLUSDT",
                        "is_valid": True,
                        "snapshot_comparison_status": "compared",
                        "exchange_close_time_ms": event_ts,
                        "poll_id": "poll-spike-1",
                        "price_return_percent": 18.5,
                        "net_quote_volume_per_second": 15000.0,
                        "net_trade_count_per_second": 180.0,
                        "quote_volume": 40_000_000.0,
                    }
                ]
            )
            cert_burst = pd.DataFrame(
                [
                    {
                        "domain": "solana-airdrop-claim24.xyz",
                        "is_valid": True,
                        "event_timestamp_ms": event_ts - 60_000,
                    },
                    {
                        "domain": "phantom-solana-verify.top",
                        "is_valid": True,
                        "event_timestamp_ms": event_ts + 30_000,
                    },
                    {
                        "domain": "api.solana.com",
                        "is_valid": True,
                        "event_timestamp_ms": event_ts,
                    },
                ]
            )

            alerts = engine.correlate(
                spike_market, baselines, cert_burst, detected_at_ms=event_ts + 5000
            )

        self.assertEqual(len(alerts), 1)
        alert = alerts[0]
        self.assertEqual(alert["symbol"], "SOLUSDT")
        self.assertEqual(alert["anomaly_type"], "correlated_scam_campaign")
        self.assertIn(alert["severity"], ("high", "critical"))
        self.assertIn("solana-airdrop-claim24.xyz", alert["suspicious_domains"])
        self.assertNotIn("api.solana.com", alert["suspicious_domains"])
        self.assertIn(":v1+", alert["model_name"])


if __name__ == "__main__":
    unittest.main()
