#!/usr/bin/env python3
"""Normalize CertStream domain events from Kafka and publish them to Kafka."""

from __future__ import annotations

import argparse
from typing import Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, DoubleType, StringType, StructField, StructType

if __package__:
    from .domain_keywords import annotate_crypto_domains
    from .streaming import CERTIFICATE_TOPIC, normalize_records
else:
    from domain_keywords import annotate_crypto_domains
    from streaming import CERTIFICATE_TOPIC, normalize_records


CERTIFICATE_OUTPUT_FIELDS = (
    "source_topic",
    "source_message_key",
    "kafka_timestamp",
    "kafka_partition",
    "kafka_offset",
    "message_bytes",
    "poll_id",
    "poll_received_at",
    "response_bytes",
    "event_type",
    "processed_at",
    "is_valid",
    "validation_errors",
    "domain",
    "is_crypto_related",
    "matched_keywords",
    "matched_ecosystems",
    "raw_value",
)


def normalize_certificate_records(kafka_records: DataFrame) -> DataFrame:
    """Keep the certificate feed's normalized fields and tag crypto ecosystems."""
    base = normalize_records(kafka_records).filter(
        F.col("source_topic") == CERTIFICATE_TOPIC
    )
    return annotate_crypto_domains(base, domain_col="domain").select(
        *CERTIFICATE_OUTPUT_FIELDS
    )


PHISHING_SCORE_SCHEMA = StructType(
    [
        StructField("domain", StringType(), False),
        StructField("phishing_probability", DoubleType(), True),
        StructField("is_phishing_pred", BooleanType(), True),
    ]
)


def score_certificate_batch(
    batch: DataFrame,
    model_handle,
    threshold: float | None = None,
) -> DataFrame:
    """Attach live ML phishing scores from a hot-reloading Model Registry handle."""
    if __package__:
        from .ml_phishing_domains import (
            PHISHING_FEATURE_COLUMNS,
            extract_domain_features,
        )
    else:
        from ml_phishing_domains import (
            PHISHING_FEATURE_COLUMNS,
            extract_domain_features,
        )

    model, meta = model_handle.get()
    effective_threshold = (
        float(threshold)
        if threshold is not None
        else float(meta.get("decision_threshold", 0.5))
    )
    model_version = f"{meta.get('model_name', 'phishing_domain')}:{meta.get('version', 'unknown')}"

    valid_domains = [
        row["domain"]
        for row in batch.filter(F.col("is_valid") & F.col("domain").isNotNull())
        .select("domain")
        .distinct()
        .collect()
    ]
    if not valid_domains:
        return (
            batch.withColumn("phishing_probability", F.lit(None).cast(DoubleType()))
            .withColumn("is_phishing_pred", F.lit(None).cast(BooleanType()))
            .withColumn("model_version", F.lit(model_version).cast(StringType()))
        )

    feats = extract_domain_features(valid_domains)
    X = feats[list(PHISHING_FEATURE_COLUMNS)].to_numpy(dtype=float)
    if hasattr(model, "predict_proba"):
        probs = model.predict_proba(X)[:, 1]
    else:
        probs = model.predict(X).astype(float)

    scored_rows = [
        (domain, round(float(prob), 6), bool(prob >= effective_threshold))
        for domain, prob in zip(valid_domains, probs)
    ]
    scores_df = batch.sparkSession.createDataFrame(
        scored_rows, schema=PHISHING_SCORE_SCHEMA
    )
    return (
        batch.join(scores_df, on="domain", how="left")
        .withColumn("model_version", F.lit(model_version).cast(StringType()))
    )


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    """Parse options for the standalone certificate-domain stream."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bootstrap-servers",
        default="127.0.0.1:9092",
        help="Kafka bootstrap servers (default: %(default)s)",
    )
    parser.add_argument(
        "--output-topic",
        default="cyber-certs-processed",
        help="Kafka topic for normalized certificate domains (default: %(default)s)",
    )
    parser.add_argument(
        "--checkpoint-location",
        default="file:///tmp/crypto-scam-radar-certificates-checkpoint",
        help="Durable Structured Streaming checkpoint path",
    )
    parser.add_argument(
        "--starting-offsets",
        choices=("earliest", "latest"),
        default="latest",
        help="Initial Kafka offsets; ignored when resuming an existing checkpoint",
    )
    parser.add_argument(
        "--trigger-interval",
        default="10 seconds",
        help="Micro-batch interval (default: %(default)s)",
    )
    parser.add_argument(
        "--max-offsets-per-trigger",
        type=int,
        default=2000,
        help="Maximum Kafka messages read per micro-batch (default: %(default)s)",
    )
    parser.add_argument(
        "--console-rows",
        type=int,
        default=20,
        help="Maximum rows printed per micro-batch (default: %(default)s)",
    )
    parser.add_argument(
        "--model-registry-uri",
        default=None,
        help=(
            "Optional Model Registry URI (local path or hdfs://.../models) to "
            "score certificate domains in the Speed Layer"
        ),
    )
    parser.add_argument(
        "--model-name",
        default="phishing_domain",
        help="Model name inside the registry (default: %(default)s)",
    )
    parser.add_argument(
        "--model-refresh-seconds",
        type=float,
        default=300.0,
        help="Periodic hot-reload check interval in seconds (default: %(default)s)",
    )
    parser.add_argument(
        "--phishing-threshold",
        type=float,
        default=None,
        help=(
            "Optional probability threshold override for is_phishing_pred "
            "(defaults to calibrated decision_threshold from Model Registry metadata)"
        ),
    )
    args = parser.parse_args(argv)
    if args.console_rows < 0:
        parser.error("--console-rows must be zero or greater")
    if args.max_offsets_per_trigger < 1:
        parser.error("--max-offsets-per-trigger must be one or greater")
    if args.output_topic == CERTIFICATE_TOPIC:
        parser.error("--output-topic must not be the input topic")
    if args.model_refresh_seconds < 0:
        parser.error("--model-refresh-seconds must be zero or greater")
    if args.phishing_threshold is not None and not 0.0 <= args.phishing_threshold <= 1.0:
        parser.error("--phishing-threshold must be between 0.0 and 1.0")
    return args


def main(argv: Sequence[str] | None = None) -> None:
    args = parse_args(argv)
    spark = SparkSession.builder.appName("crypto-scam-radar-certificates").getOrCreate()

    model_handle = None
    if args.model_registry_uri:
        if __package__:
            from .model_registry import HotReloadingModelHandle, ModelRegistry
        else:
            from model_registry import HotReloadingModelHandle, ModelRegistry

        registry = ModelRegistry(base_uri=args.model_registry_uri)
        model_handle = HotReloadingModelHandle(
            registry=registry,
            model_name=args.model_name,
            refresh_interval_seconds=args.model_refresh_seconds,
        )
        print(
            f"Loaded Speed-Layer phishing model {model_handle.model_name}:"
            f"{model_handle.version} from {registry.base_uri} "
            f"(hot-reload every {args.model_refresh_seconds:.0f}s)"
        )

    kafka_records = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_servers)
        .option("kafka.group.id", "cyber-certs-spark")
        .option("subscribe", CERTIFICATE_TOPIC)
        .option("startingOffsets", args.starting_offsets)
        .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
        .option("includeHeaders", "true")
        .option("kafka.allow.auto.create.topics", "false")
        .load()
    )
    normalized = normalize_certificate_records(kafka_records)

    def write_batch(batch: DataFrame, batch_id: int) -> None:
        """Log each micro-batch, optionally score with ML, and publish to Kafka."""
        output_batch = (
            score_certificate_batch(
                batch, model_handle, threshold=args.phishing_threshold
            )
            if model_handle is not None
            else batch
        )
        output_batch.persist()
        try:
            count = output_batch.count()
            if model_handle is not None:
                flagged = output_batch.filter(F.col("is_phishing_pred") == True).count()  # noqa: E712
                print(
                    f"Micro-batch {batch_id}: certificate-domain records={count}, "
                    f"phishing_flagged={flagged} (model={model_handle.version})"
                )
            else:
                print(f"Micro-batch {batch_id}: certificate-domain records={count}")
            if args.console_rows:
                output_batch.show(args.console_rows, truncate=False)
            (
                output_batch.select(
                    F.to_json(
                        F.struct(*[F.col(name) for name in output_batch.columns])
                    ).alias("value")
                )
                .write.format("kafka")
                .option("kafka.bootstrap.servers", args.bootstrap_servers)
                .option("topic", args.output_topic)
                .save()
            )
        finally:
            output_batch.unpersist()

    query = (
        normalized.writeStream.foreachBatch(write_batch)
        .option("checkpointLocation", args.checkpoint_location)
        .trigger(processingTime=args.trigger_interval)
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
