#!/usr/bin/env python3
"""Compute per-symbol batch baselines from curated Parquet and persist to Parquet/HBase."""

from __future__ import annotations

import argparse
import time
from typing import Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


DEFAULT_CURATED_MARKET_PATH = "hdfs://localhost:9000/data/curated/crypto-market"
DEFAULT_BASELINES_PARQUET_PATH = "hdfs://localhost:9000/data/curated/symbol-baselines"
DEFAULT_HBASE_STATE_TABLE = "crypto_scam_radar:symbol_state"


def compute_symbol_baselines(
    curated_market: DataFrame,
    min_samples: int = 5,
    computed_at_ms: int | None = None,
) -> DataFrame:
    """Compute robust (median/MAD/p95) and classical (mean/std) per-symbol baselines.

    Uses ``compared`` valid snapshots from the curated Binance Parquet dataset.
    Symbols with fewer than ``min_samples`` compared observations are excluded.
    """
    if min_samples < 1:
        raise ValueError("min_samples must be at least 1")

    run_ts_ms = int(computed_at_ms if computed_at_ms is not None else time.time() * 1000)

    valid = curated_market.filter(
        F.col("is_valid")
        & (F.col("snapshot_comparison_status") == "compared")
        & F.col("snapshot_interval_seconds").isNotNull()
        & (F.col("snapshot_interval_seconds") > 0)
        & F.col("price_return_percent").isNotNull()
    )

    summary = (
        valid.groupBy("symbol")
        .agg(
            F.count("*").cast("long").alias("sample_count"),
            F.percentile_approx("price_return_percent", 0.5, 10000)
            .cast("double")
            .alias("median_price_return_pct"),
            F.avg("price_return_percent")
            .cast("double")
            .alias("mean_price_return_pct"),
            F.coalesce(F.stddev_samp("price_return_percent"), F.lit(0.0))
            .cast("double")
            .alias("std_price_return_pct"),
            F.percentile_approx(F.abs(F.col("price_return_percent")), 0.95, 10000)
            .cast("double")
            .alias("p95_abs_return_pct"),
            F.percentile_approx("net_quote_volume_per_second", 0.5, 10000)
            .cast("double")
            .alias("median_volume_rate"),
            F.percentile_approx("net_trade_count_per_second", 0.5, 10000)
            .cast("double")
            .alias("median_trade_rate"),
            F.percentile_approx("quote_volume", 0.5, 10000)
            .cast("double")
            .alias("median_quote_volume_24h"),
            F.min("exchange_close_time_ms").cast("long").alias("first_close_time_ms"),
            F.max("exchange_close_time_ms").cast("long").alias("last_close_time_ms"),
        )
        .filter(F.col("sample_count") >= min_samples)
    )

    medians = F.broadcast(
        summary.select(
            "symbol",
            "median_price_return_pct",
            "median_volume_rate",
            "median_trade_rate",
            "median_quote_volume_24h",
        )
    )

    mads = (
        valid.join(medians, on="symbol", how="inner")
        .groupBy("symbol")
        .agg(
            F.percentile_approx(
                F.abs(F.col("price_return_percent") - F.col("median_price_return_pct")),
                0.5,
                10000,
            )
            .cast("double")
            .alias("mad_price_return_pct"),
            F.percentile_approx(
                F.abs(F.col("net_quote_volume_per_second") - F.col("median_volume_rate")),
                0.5,
                10000,
            )
            .cast("double")
            .alias("mad_volume_rate"),
            F.percentile_approx(
                F.abs(F.col("net_trade_count_per_second") - F.col("median_trade_rate")),
                0.5,
                10000,
            )
            .cast("double")
            .alias("mad_trade_rate"),
            F.percentile_approx(
                F.abs(F.col("quote_volume") - F.col("median_quote_volume_24h")),
                0.5,
                10000,
            )
            .cast("double")
            .alias("mad_quote_volume_24h"),
        )
    )

    return (
        summary.join(mads, on="symbol", how="inner")
        .select(
            "symbol",
            "sample_count",
            "median_price_return_pct",
            "mad_price_return_pct",
            "mean_price_return_pct",
            "std_price_return_pct",
            "p95_abs_return_pct",
            "median_volume_rate",
            "mad_volume_rate",
            "median_trade_rate",
            "mad_trade_rate",
            "median_quote_volume_24h",
            "mad_quote_volume_24h",
            "first_close_time_ms",
            "last_close_time_ms",
            F.lit(run_ts_ms).cast("long").alias("computed_at_ms"),
        )
    )


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    """Parse CLI options for the batch baseline computation job."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--curated-market-path",
        default=DEFAULT_CURATED_MARKET_PATH,
        help="Input curated market Parquet path",
    )
    parser.add_argument(
        "--output-parquet",
        default=DEFAULT_BASELINES_PARQUET_PATH,
        help="Output Parquet path for computed per-symbol baselines",
    )
    parser.add_argument(
        "--min-samples",
        type=int,
        default=5,
        help="Minimum compared snapshots required per symbol (default: %(default)s)",
    )
    parser.add_argument(
        "--hbase-thrift-host",
        default=None,
        help="Enable HBase baseline CF writes through this HBase Thrift host",
    )
    parser.add_argument(
        "--hbase-thrift-port",
        type=int,
        default=9090,
        help="HBase Thrift port (default: %(default)s)",
    )
    parser.add_argument(
        "--hbase-state-table",
        default=DEFAULT_HBASE_STATE_TABLE,
        help="HBase table for symbol baselines (default: %(default)s)",
    )
    args = parser.parse_args(argv)
    if args.min_samples < 1:
        parser.error("--min-samples must be at least 1")
    if not 1 <= args.hbase_thrift_port <= 65535:
        parser.error("--hbase-thrift-port must be between 1 and 65535")
    if not args.hbase_state_table.strip():
        parser.error("--hbase-state-table must not be empty")
    return args


def main(argv: Sequence[str] | None = None) -> None:
    args = parse_args(argv)
    spark = (
        SparkSession.builder.appName("crypto-scam-radar-batch-baselines")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    baseline_store = None
    try:
        if args.hbase_thrift_host:
            if __package__:
                from .hbase_store import HBaseBaselineStore
            else:
                from hbase_store import HBaseBaselineStore

            baseline_store = HBaseBaselineStore(
                host=args.hbase_thrift_host,
                port=args.hbase_thrift_port,
                table_name=args.hbase_state_table,
            )

        curated = spark.read.parquet(args.curated_market_path)
        baselines = compute_symbol_baselines(
            curated, min_samples=args.min_samples
        ).persist()
        try:
            symbol_count = baselines.count()
            (
                baselines.write.mode("overwrite")
                .option("compression", "snappy")
                .parquet(args.output_parquet)
            )
            print(
                f"Computed baselines -> {args.output_parquet}: symbols={symbol_count}"
            )
            if baseline_store:
                written = baseline_store.write(baselines.toLocalIterator())
                print(
                    f"HBase baseline CF upserts -> {args.hbase_state_table}: "
                    f"rows={written}"
                )
        finally:
            baselines.unpersist()
    finally:
        if baseline_store:
            baseline_store.close()
        spark.stop()


if __name__ == "__main__":
    main()
