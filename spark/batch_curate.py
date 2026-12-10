#!/usr/bin/env python3
"""Curate raw HDFS Binance and CertStream archives into partitioned Parquet."""

from __future__ import annotations

import argparse
from typing import Sequence

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, MapType, StringType, StructField, StructType

if __package__:
    from .domain_keywords import annotate_crypto_domains
else:
    from domain_keywords import annotate_crypto_domains


DEFAULT_RAW_MARKET_PATH = "hdfs://localhost:9000/data/raw/crypto-market"
DEFAULT_CURATED_MARKET_PATH = "hdfs://localhost:9000/data/curated/crypto-market"
DEFAULT_RAW_CERTS_PATH = "hdfs://localhost:9000/data/raw/cyber-certs"
DEFAULT_CURATED_CERTS_PATH = "hdfs://localhost:9000/data/curated/cyber-certs"

MARKET_MAP_SCHEMA = MapType(StringType(), StringType(), valueContainsNull=True)
MARKET_ENVELOPE_SCHEMA = StructType(
    [
        StructField("poll_id", StringType(), True),
        StructField("poll_received_at", StringType(), True),
        StructField("value", MARKET_MAP_SCHEMA, True),
    ]
)
CERT_ENVELOPE_SCHEMA = StructType(
    [
        StructField("timestamp", LongType(), True),
        StructField("value", StringType(), True),
    ]
)
# Matches both quoted JSON and NiFi's unquoted ReplaceText certificate archive lines.
CERT_LINE_REGEX = r'^\{"timestamp"\s*:\s*(\d+)\s*,\s*"value"\s*:\s*"?(.*?)"?\s*\}$'


def curate_market_raw(raw_lines: DataFrame) -> DataFrame:
    """Parse, validate, deduplicate, and compute per-symbol deltas on raw Binance lines.

    Expects a DataFrame with a string ``value`` column (as produced by
    ``spark.read.text``). Supports both NiFi's wrapped archive envelope
    (``{"poll_id", "poll_received_at", "value": {...}}``) and flat ticker JSON.
    Invalid lines are retained with ``is_valid=false`` for auditability.
    """
    parsed = (
        raw_lines.select(F.col("value").alias("raw_line"))
        .filter(F.trim(F.col("raw_line")) != "")
        .withColumn("envelope", F.from_json("raw_line", MARKET_ENVELOPE_SCHEMA))
        .withColumn("flat_record", F.from_json("raw_line", MARKET_MAP_SCHEMA))
    )

    # Prefer the wrapped NiFi envelope; fall back to flat JSON if it carries a symbol.
    has_envelope = F.col("envelope.value").isNotNull()
    record = F.when(has_envelope, F.col("envelope.value")).when(
        F.col("flat_record").isNotNull() & F.col("flat_record").getItem("symbol").isNotNull(),
        F.col("flat_record"),
    )

    poll_id = F.when(has_envelope, F.trim(F.col("envelope.poll_id")))
    poll_received_at = F.when(has_envelope, F.trim(F.col("envelope.poll_received_at")))

    symbol = F.upper(F.trim(record.getItem("symbol")))
    last_price = record.getItem("lastPrice").cast("double")
    price_change_percent = record.getItem("priceChangePercent").cast("double")
    weighted_avg_price = record.getItem("weightedAvgPrice").cast("double")
    base_volume = record.getItem("volume").cast("double")
    quote_volume = record.getItem("quoteVolume").cast("double")
    trade_count = record.getItem("count").cast("long")
    open_time_ms = record.getItem("openTime").cast("long")
    close_time_ms = record.getItem("closeTime").cast("long")

    validation_errors = F.filter(
        F.array(
            F.when(record.isNull(), F.lit("invalid_json")),
            F.when(symbol.isNull() | (symbol == ""), F.lit("missing_symbol")),
            F.when(
                last_price.isNull() | (last_price <= 0), F.lit("invalid_last_price")
            ),
            F.when(
                price_change_percent.isNull(),
                F.lit("invalid_price_change_percent"),
            ),
            F.when(
                quote_volume.isNull() | (quote_volume < 0),
                F.lit("invalid_quote_volume"),
            ),
            F.when(
                trade_count.isNull() | (trade_count < 0),
                F.lit("invalid_trade_count"),
            ),
            F.when(
                close_time_ms.isNull() | (close_time_ms <= 0),
                F.lit("invalid_close_time"),
            ),
        ),
        lambda err: err.isNotNull(),
    )

    normalized = parsed.select(
        poll_id.alias("poll_id"),
        poll_received_at.alias("poll_received_at"),
        (F.size(validation_errors) == 0).alias("is_valid"),
        validation_errors.alias("validation_errors"),
        symbol.alias("symbol"),
        last_price.alias("last_price"),
        price_change_percent.alias("price_change_percent"),
        weighted_avg_price.alias("weighted_avg_price"),
        base_volume.alias("base_volume"),
        quote_volume.alias("quote_volume"),
        trade_count.alias("trade_count"),
        open_time_ms.alias("open_time_ms"),
        close_time_ms.alias("exchange_close_time_ms"),
        F.when(
            close_time_ms.isNotNull() & (close_time_ms > 0),
            F.date_format(F.timestamp_millis(close_time_ms), "yyyy-MM-dd"),
        )
        .otherwise(F.lit("unknown"))
        .alias("event_date"),
        F.col("raw_line"),
    )

    # Deduplicate valid (symbol, exchange_close_time_ms) snapshots before computing deltas.
    dedup_window = Window.partitionBy("symbol", "exchange_close_time_ms").orderBy(
        F.col("poll_received_at").asc_nulls_last(),
        F.col("poll_id").asc_nulls_last(),
    )
    valid_unique = (
        normalized.filter(F.col("is_valid"))
        .withColumn("_dup_rank", F.row_number().over(dedup_window))
        .filter(F.col("_dup_rank") == 1)
        .drop("_dup_rank")
    )

    delta_window = Window.partitionBy("symbol").orderBy("exchange_close_time_ms")
    prev_close = F.lag("exchange_close_time_ms").over(delta_window)
    prev_price = F.lag("last_price").over(delta_window)
    prev_trades = F.lag("trade_count").over(delta_window)
    prev_volume = F.lag("quote_volume").over(delta_window)

    interval_sec = (F.col("exchange_close_time_ms") - prev_close) / F.lit(1000.0)
    trade_delta = F.col("trade_count") - prev_trades
    volume_delta = F.col("quote_volume") - prev_volume
    has_prev = prev_close.isNotNull() & (interval_sec > 0)

    valid_with_deltas = valid_unique.select(
        "poll_id",
        "poll_received_at",
        "is_valid",
        "validation_errors",
        "symbol",
        "last_price",
        "price_change_percent",
        "weighted_avg_price",
        "base_volume",
        "quote_volume",
        "trade_count",
        "open_time_ms",
        "exchange_close_time_ms",
        F.when(has_prev, interval_sec).cast("double").alias("snapshot_interval_seconds"),
        F.when(has_prev, ((F.col("last_price") / prev_price) - F.lit(1.0)) * F.lit(100.0))
        .cast("double")
        .alias("price_return_percent"),
        F.when(has_prev, trade_delta).cast("long").alias("net_trade_count_delta"),
        F.when(has_prev, trade_delta / interval_sec)
        .cast("double")
        .alias("net_trade_count_per_second"),
        F.when(has_prev, volume_delta).cast("double").alias("net_quote_volume_delta"),
        F.when(has_prev, volume_delta / interval_sec)
        .cast("double")
        .alias("net_quote_volume_per_second"),
        F.when(has_prev, F.lit("compared"))
        .otherwise(F.lit("baseline"))
        .alias("snapshot_comparison_status"),
        "event_date",
    )

    invalid_rows = normalized.filter(~F.col("is_valid")).select(
        "poll_id",
        "poll_received_at",
        "is_valid",
        "validation_errors",
        "symbol",
        "last_price",
        "price_change_percent",
        "weighted_avg_price",
        "base_volume",
        "quote_volume",
        "trade_count",
        "open_time_ms",
        "exchange_close_time_ms",
        F.lit(None).cast("double").alias("snapshot_interval_seconds"),
        F.lit(None).cast("double").alias("price_return_percent"),
        F.lit(None).cast("long").alias("net_trade_count_delta"),
        F.lit(None).cast("double").alias("net_trade_count_per_second"),
        F.lit(None).cast("double").alias("net_quote_volume_delta"),
        F.lit(None).cast("double").alias("net_quote_volume_per_second"),
        F.lit("invalid").alias("snapshot_comparison_status"),
        "event_date",
    )

    return valid_with_deltas.unionByName(invalid_rows)


def curate_cert_raw(raw_lines: DataFrame) -> DataFrame:
    """Parse, normalize, validate, and extract lexical features from raw cert lines.

    Handles both valid JSON (``{"timestamp": ..., "value": "example.com"}``)
    and NiFi's unquoted ``ReplaceText`` archive format
    (``{"timestamp": ..., "value": example.com}``).
    """
    trimmed = F.trim(F.col("raw_line"))
    parsed = (
        raw_lines.select(F.col("value").alias("raw_line"))
        .filter(F.trim(F.col("raw_line")) != "")
        .withColumn("json_env", F.from_json(trimmed, CERT_ENVELOPE_SCHEMA))
        .withColumn(
            "regex_ts",
            F.regexp_extract(trimmed, CERT_LINE_REGEX, 1),
        )
        .withColumn(
            "regex_val",
            F.regexp_extract(trimmed, CERT_LINE_REGEX, 2),
        )
    )

    event_timestamp_ms = F.coalesce(
        F.col("json_env.timestamp"),
        F.when(F.col("regex_ts") != "", F.col("regex_ts").cast("long")),
    )
    raw_domain = F.coalesce(
        F.col("json_env.value"),
        F.when(F.col("regex_ts") != "", F.col("regex_val")),
    )
    domain = F.regexp_replace(F.lower(F.trim(raw_domain)), r"\.$", "")

    validation_errors = F.filter(
        F.array(
            F.when(
                event_timestamp_ms.isNull() | (event_timestamp_ms <= 0),
                F.lit("invalid_timestamp"),
            ),
            F.when(domain.isNull() | (domain == ""), F.lit("missing_domain")),
            F.when(F.length(domain) > 253, F.lit("domain_too_long")),
            F.when(domain.rlike(r"\s"), F.lit("domain_contains_whitespace")),
        ),
        lambda err: err.isNotNull(),
    )

    is_valid = F.size(validation_errors) == 0
    clean_for_labels = F.regexp_replace(domain, r"^\*\.", "")
    labels = F.split(clean_for_labels, r"\.")
    label_count = F.size(labels)

    curated = parsed.select(
        event_timestamp_ms.alias("event_timestamp_ms"),
        is_valid.alias("is_valid"),
        validation_errors.alias("validation_errors"),
        domain.alias("domain"),
        raw_domain.alias("raw_value"),
        F.when(is_valid & (label_count >= 2), F.element_at(labels, -1))
        .otherwise(F.lit(None).cast("string"))
        .alias("tld"),
        F.when(is_valid, F.length(domain)).cast("int").alias("domain_length"),
        F.when(is_valid, F.greatest(label_count - F.lit(2), F.lit(0)))
        .cast("int")
        .alias("subdomain_depth"),
        F.when(is_valid, F.length(F.regexp_replace(domain, r"[^0-9]", "")))
        .cast("int")
        .alias("digit_count"),
        F.when(is_valid, F.length(F.regexp_replace(domain, r"[^-]", "")))
        .cast("int")
        .alias("hyphen_count"),
        F.when(is_valid, domain.startswith("*."))
        .otherwise(F.lit(False))
        .alias("is_wildcard"),
        F.when(
            event_timestamp_ms.isNotNull() & (event_timestamp_ms > 0),
            F.date_format(F.timestamp_millis(event_timestamp_ms), "yyyy-MM-dd"),
        )
        .otherwise(F.lit("unknown"))
        .alias("event_date"),
    )

    annotated = annotate_crypto_domains(curated, domain_col="domain")
    valid_dedup = annotated.filter(F.col("is_valid")).dropDuplicates(
        ["domain", "event_timestamp_ms"]
    )
    invalid_rows = annotated.filter(~F.col("is_valid"))
    return valid_dedup.unionByName(invalid_rows)


def write_curated_parquet(
    df: DataFrame, output_path: str, write_mode: str = "overwrite"
) -> None:
    """Write a curated DataFrame as Snappy-compressed Parquet partitioned by date."""
    (
        df.write.mode(write_mode)
        .option("compression", "snappy")
        .partitionBy("event_date")
        .parquet(output_path)
    )


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    """Parse CLI options for the raw-to-curated Parquet ETL job."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--dataset",
        choices=("market", "certs", "all"),
        default="all",
        help="Which dataset(s) to curate (default: %(default)s)",
    )
    parser.add_argument(
        "--raw-market-path",
        default=DEFAULT_RAW_MARKET_PATH,
        help="Input HDFS/local path for raw Binance JSONL archives",
    )
    parser.add_argument(
        "--curated-market-path",
        default=DEFAULT_CURATED_MARKET_PATH,
        help="Output Parquet path for curated Binance snapshots",
    )
    parser.add_argument(
        "--raw-certs-path",
        default=DEFAULT_RAW_CERTS_PATH,
        help="Input HDFS/local path for raw CertStream archives",
    )
    parser.add_argument(
        "--curated-certs-path",
        default=DEFAULT_CURATED_CERTS_PATH,
        help="Output Parquet path for curated certificate domains",
    )
    parser.add_argument(
        "--write-mode",
        choices=("overwrite", "append"),
        default="overwrite",
        help="Parquet write mode; overwrite uses dynamic partition overwrite",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> None:
    args = parse_args(argv)
    spark = (
        SparkSession.builder.appName("crypto-scam-radar-batch-curate")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    try:
        if args.dataset in ("market", "all"):
            raw_market = (
                spark.read.option("recursiveFileLookup", "true").text(
                    args.raw_market_path
                )
            )
            curated_market = curate_market_raw(raw_market).persist()
            try:
                stats = curated_market.agg(
                    F.count("*").alias("total"),
                    F.sum(F.when(F.col("is_valid"), 1).otherwise(0)).alias("valid"),
                    F.countDistinct("symbol").alias("symbols"),
                    F.countDistinct("event_date").alias("dates"),
                ).first()
                write_curated_parquet(
                    curated_market, args.curated_market_path, args.write_mode
                )
                print(
                    f"Curated market Parquet -> {args.curated_market_path}: "
                    f"total={stats.total}, valid={stats.valid}, "
                    f"symbols={stats.symbols}, dates={stats.dates}"
                )
            finally:
                curated_market.unpersist()

        if args.dataset in ("certs", "all"):
            raw_certs = (
                spark.read.option("recursiveFileLookup", "true").text(
                    args.raw_certs_path
                )
            )
            curated_certs = curate_cert_raw(raw_certs).persist()
            try:
                stats = curated_certs.agg(
                    F.count("*").alias("total"),
                    F.sum(F.when(F.col("is_valid"), 1).otherwise(0)).alias("valid"),
                    F.countDistinct("domain").alias("domains"),
                    F.countDistinct("event_date").alias("dates"),
                ).first()
                write_curated_parquet(
                    curated_certs, args.curated_certs_path, args.write_mode
                )
                print(
                    f"Curated certs Parquet -> {args.curated_certs_path}: "
                    f"total={stats.total}, valid={stats.valid}, "
                    f"domains={stats.domains}, dates={stats.dates}"
                )
            finally:
                curated_certs.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
