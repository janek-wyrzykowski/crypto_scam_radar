#!/usr/bin/env python3
"""Train, evaluate, and promote Milestone 3 ML models across multiple scenarios.

Reads curated Parquet from HDFS (or local disk), runs multi-scenario evaluation
for both Market Anomaly Detection (M1/M2/M3) and Phishing Domain Classification
(P1/P2/P3), promotes the winning models into the Model Registry (``/models/``),
and writes JSON + Markdown evaluation tables for Milestone 3 test documentation.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any, Sequence

import pandas as pd

if __package__:
    from .ml_market_anomaly import (
        MARKET_MODEL_NAME,
        build_market_features,
        evaluate_market_models,
    )
    from .ml_phishing_domains import (
        PHISHING_MODEL_NAME,
        evaluate_phishing_models,
    )
    from .model_registry import DEFAULT_REGISTRY_URI, ModelRegistry
else:
    from ml_market_anomaly import (
        MARKET_MODEL_NAME,
        build_market_features,
        evaluate_market_models,
    )
    from ml_phishing_domains import (
        PHISHING_MODEL_NAME,
        evaluate_phishing_models,
    )
    from model_registry import DEFAULT_REGISTRY_URI, ModelRegistry


DEFAULT_CURATED_MARKET_PATH = "hdfs://localhost:9000/data/curated/crypto-market"
DEFAULT_BASELINES_PATH = "hdfs://localhost:9000/data/curated/symbol-baselines"
DEFAULT_CURATED_CERTS_PATH = "hdfs://localhost:9000/data/curated/cyber-certs"


def _load_parquet_pandas(path: str, max_rows: int | None = None) -> pd.DataFrame:
    """Load Parquet via PySpark (supports HDFS URIs cleanly) into a bounded DataFrame."""
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName("crypto-scam-radar-ml-eval")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    df = spark.read.parquet(path)
    if max_rows is not None and max_rows > 0:
        df = df.limit(max_rows)
    return df.toPandas()


def format_evaluation_markdown(report: dict[str, Any]) -> str:
    """Render concise Markdown tables ready for Milestone 3 Test Documentation."""
    lines = ["# Milestone 3 ML Model Evaluation Summary", ""]

    if "market" in report:
        m = report["market"]
        policy = m.get("selection_policy", {})
        lines.extend(
            [
                "## 1. Market Anomaly Detection (Binance Telemetry)",
                f"- Train rows: `{m['train_rows']}`, Test rows: `{m['test_rows']}`",
                f"- Promoted best model: **`{m['best_model_name']}`** (mean F1 = `{m['mean_f1_by_model'][m['best_model_name']]}`)",
            ]
        )
        if policy:
            lines.append(
                f"- Selection policy: `{policy.get('selection_reason')}` "
                f"(live alert cap = `{policy.get('max_live_alert_rate', 0.05) * 100:.1f}%`, "
                f"eligible = `{policy.get('eligible_models', [])}`)"
            )
        lines.extend(
            [
                "",
                "| Scenario | Model | Precision | Recall | F1 | ROC-AUC | PR-AUC | Latency (ms/1k) |",
                "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |",
            ]
        )
        for scen, models in m["scenarios"].items():
            for model_name, metrics in models.items():
                lines.append(
                    f"| `{scen}` | `{model_name}` | {metrics['precision']:.4f} | "
                    f"{metrics['recall']:.4f} | {metrics['f1']:.4f} | "
                    f"{metrics.get('roc_auc', 0.0):.4f} | {metrics.get('pr_auc', 0.0):.4f} | "
                    f"{metrics['latency_ms_per_1k']:.3f} |"
                )
        untouched = m.get("untouched_live", {}).get("models", {})
        if untouched:
            lines.extend(
                [
                    "",
                    "### Untouched Live Test Stability",
                    "| Model | Alerts | Alert Rate | Train Time (ms) | Latency (ms/1k) |",
                    "| --- | ---: | ---: | ---: | ---: |",
                ]
            )
            for model_name, stats in untouched.items():
                lines.append(
                    f"| `{model_name}` | {stats['alert_count']} | "
                    f"{stats['alert_rate'] * 100:.2f}% | {stats['train_time_ms']:.2f} | "
                    f"{stats['latency_ms_per_1k']:.3f} |"
                )
        lines.append("")

    if "phishing" in report:
        p = report["phishing"]
        lines.extend(
            [
                "## 2. Phishing / Typosquatting Domain Classification",
                f"- Benchmark rows: `{p['benchmark_rows']}`",
                f"- Promoted best model: **`{p['best_model_name']}`** (mean F1 = `{p['mean_f1_by_model'][p['best_model_name']]}`)",
            ]
        )
        if "decision_threshold" in p:
            lines.append(
                f"- Calibrated decision threshold: `{p['decision_threshold']}` "
                f"(validation max FPR = `{p.get('calibration_max_fpr', 0.02) * 100:.1f}%`)"
            )
        lines.extend(
            [
                "",
                "| Scenario | Model | Thr | Precision | Recall | F1 | FPR | ROC-AUC | PR-AUC | Latency (ms/1k) |",
                "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
            ]
        )
        for scen, models in p["scenarios"].items():
            for model_name, metrics in models.items():
                lines.append(
                    f"| `{scen}` | `{model_name}` | {metrics.get('decision_threshold', 0.5):.2f} | "
                    f"{metrics['precision']:.4f} | "
                    f"{metrics['recall']:.4f} | {metrics['f1']:.4f} | "
                    f"{metrics['fpr']:.4f} | {metrics.get('roc_auc', 0.0):.4f} | "
                    f"{metrics.get('pr_auc', 0.0):.4f} | {metrics['latency_ms_per_1k']:.3f} |"
                )
        live = p.get("live_hdfs_scoring", {})
        if live.get("scored_rows", 0) > 0:
            lines.extend(
                [
                    "",
                    f"- Live HDFS domain scoring: scored `{live['scored_rows']}` unique domains, "
                    f"flagged `{live['flagged_count']}` ({live['flagged_rate'] * 100:.2f}%).",
                ]
            )
        lines.append("")

    return "\n".join(lines)


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--curated-market-path",
        default=DEFAULT_CURATED_MARKET_PATH,
        help="Input curated market Parquet path",
    )
    parser.add_argument(
        "--baselines-path",
        default=DEFAULT_BASELINES_PATH,
        help="Input symbol baselines Parquet path",
    )
    parser.add_argument(
        "--curated-certs-path",
        default=DEFAULT_CURATED_CERTS_PATH,
        help="Input curated certificate domains Parquet path",
    )
    parser.add_argument(
        "--registry-uri",
        default=DEFAULT_REGISTRY_URI,
        help="Model Registry URI (HDFS or local path)",
    )
    parser.add_argument(
        "--output-dir",
        default="evaluation_reports",
        help="Local directory for JSON and Markdown evaluation summaries",
    )
    parser.add_argument(
        "--max-market-rows",
        type=int,
        default=200000,
        help="Cap rows loaded into driver memory for single-node evaluation (default: %(default)s)",
    )
    parser.add_argument(
        "--skip-market",
        action="store_true",
        help="Skip market anomaly evaluation",
    )
    parser.add_argument(
        "--skip-phishing",
        action="store_true",
        help="Skip phishing domain evaluation",
    )
    parser.add_argument(
        "--min-f1",
        type=float,
        default=0.60,
        help="Minimum mean F1 quality gate required to promote a model to latest.json (default: %(default)s)",
    )
    parser.add_argument(
        "--force-promote",
        action="store_true",
        help="Bypass the quality gate and force promotion to latest.json",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Random seed for deterministic scenario splits",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> None:
    args = parse_args(argv)
    registry = ModelRegistry(base_uri=args.registry_uri)
    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    report: dict[str, Any] = {}

    if not args.skip_market:
        curated_market = _load_parquet_pandas(
            args.curated_market_path, max_rows=args.max_market_rows
        )
        baselines = _load_parquet_pandas(args.baselines_path)
        features = build_market_features(curated_market, baselines)
        features = features.sort_values("exchange_close_time_ms").reset_index(drop=True)
        split_idx = int(len(features) * 0.7)
        train_df = features.iloc[:split_idx].copy()
        test_df = features.iloc[split_idx:].copy()

        m_eval = evaluate_market_models(train_df, test_df, seed=args.seed)
        best_model = m_eval.pop("best_model")
        best_market_f1 = m_eval["mean_f1_by_model"][m_eval["best_model_name"]]
        meta = registry.save_model(
            model_name=MARKET_MODEL_NAME,
            model_obj=best_model,
            metadata={
                "algorithm": m_eval["best_model_name"],
                "best_mean_f1": best_market_f1,
                "selection_policy": m_eval["selection_policy"],
                "feature_columns": m_eval["feature_columns"],
                "feature_definitions": m_eval["feature_definitions"],
                "mean_f1_by_model": m_eval["mean_f1_by_model"],
                "train_rows": m_eval["train_rows"],
                "test_rows": m_eval["test_rows"],
            },
            metric_key="best_mean_f1",
            min_score=args.min_f1,
            require_improvement=False,
            force=args.force_promote,
        )
        m_eval["registry_metadata"] = meta
        report["market"] = m_eval

    if not args.skip_phishing:
        live_certs = None
        try:
            live_certs = _load_parquet_pandas(args.curated_certs_path)
        except Exception as exc:
            print(f"Note: could not load live certs Parquet ({exc}); running benchmark only.")

        p_eval = evaluate_phishing_models(live_domains_df=live_certs, seed=args.seed)
        best_model = p_eval.pop("best_model")
        best_phishing_f1 = p_eval["mean_f1_by_model"][p_eval["best_model_name"]]
        meta = registry.save_model(
            model_name=PHISHING_MODEL_NAME,
            model_obj=best_model,
            metadata={
                "algorithm": p_eval["best_model_name"],
                "best_mean_f1": best_phishing_f1,
                "decision_threshold": p_eval["decision_threshold"],
                "calibration_max_fpr": p_eval["calibration_max_fpr"],
                "feature_columns": p_eval["feature_columns"],
                "feature_definitions": p_eval["feature_definitions"],
                "mean_f1_by_model": p_eval["mean_f1_by_model"],
                "benchmark_rows": p_eval["benchmark_rows"],
            },
            metric_key="best_mean_f1",
            min_score=args.min_f1,
            require_improvement=False,
            force=args.force_promote,
        )
        p_eval["registry_metadata"] = meta
        report["phishing"] = p_eval

    json_path = out_dir / "ml_evaluation_report.json"
    md_path = out_dir / "ml_evaluation_summary.md"
    json_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    md_text = format_evaluation_markdown(report)
    md_path.write_text(md_text + "\n", encoding="utf-8")

    print(md_text)
    print(f"Saved JSON report -> {json_path}")
    print(f"Saved Markdown summary -> {md_path}")


if __name__ == "__main__":
    main()
