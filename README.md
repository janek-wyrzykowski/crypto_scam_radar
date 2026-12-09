# Crypto Scam Radar

A Big Data Analytics project at Warsaw University of Technology (Team Podgrzybki).
The platform collects real-time Binance cryptocurrency market snapshots and
Certificate Transparency (CertStream) domain events to detect coordinated market
manipulation and phishing campaigns.

## System Architecture (Two-Server Lambda Architecture)

The platform follows a **Lambda Architecture** deployed across two hosts:

1. **External VPS (`home.pl sp. z o.o.`):** Runs `certstream-server-rust` (Docker `:8080`)
   and `python/batch_forwarder.py`, batching Certificate Transparency domain events
   over TCP to NiFi so CT aggregation does not compete with the core Big Data stack.
2. **Private Linux Server (`tartaros`, Ubuntu 24.04.5 LTS):** Hosts Apache NiFi 2.12.0,
   Apache Kafka 3.6.1, Apache Hadoop HDFS 3.3.6, Apache HBase 2.5.16, and Apache Spark 3.5.9.

```text
External Sources         Ingestion & Broker            Lambda Layers (tartaros)
----------------         ------------------            ------------------------
Binance 24h API ---> NiFi (10s poll + Groovy fork)
                      |--> Kafka: crypto-market -----> [Speed] Spark streaming.py
                      |                                  |-> Kafka: crypto-processed
                      |                                  `-> HBase: symbol_state (latest/meta)
                      `--> (every 10 min) -----------> [Batch] HDFS: /data/raw/crypto-market
                                                         -> Spark batch_curate.py -> /data/curated/ (Parquet)
                                                         -> Spark batch_baselines.py -> HBase: symbol_state (baseline)
                                                         -> Spark ML Training -> HDFS Model Registry (/models/)
                                                                                   `-> loaded by Speed Layer inference

CertStream (VPS) --> NiFi (TCP :9999 + regex filter)
                      `--> Kafka: cyber-certs -------> [Speed] Spark certificates_streaming.py
                             |                           `-> Kafka: cyber-certs-processed
                             `--> NiFi archiver -----> [Batch] HDFS: /data/raw/cyber-certs
                                                         -> Spark batch_curate.py -> /data/curated/ (Parquet)
```

| Layer | Technologies | Responsibilities |
| --- | --- | --- |
| **Ingestion & Broker** | Docker `certstream-server-rust`, `python/batch_forwarder.py`, Apache NiFi 2.12.0, Apache Kafka 3.6.1 | 10 s Binance polling with 10-min Groovy HDFS fork; batched CertStream TCP ingestion with multi-ecosystem regex filtering (`spark/domain_keywords.py`); durable 7-day Kafka buffering (`crypto-market`, `cyber-certs`). |
| **Speed Layer** | Apache Spark 3.5.9 Structured Streaming | Real-time normalization, validation, per-symbol stateful delta computation (`streaming.py`), crypto ecosystem domain tagging (`certificates_streaming.py`), and (PM3) streaming anomaly inference using models loaded from `/models/`. |
| **Batch Layer** | Apache Hadoop HDFS 3.3.6, Spark Batch (`batch_curate.py`, `batch_baselines.py`) | Live raw archival under `/data/raw/`, Snappy-compressed date-partitioned Parquet curation under `/data/curated/`, per-symbol robust baseline computation (median/MAD/p95), and (PM3) offline ML training & evaluation exporting versioned artifacts to `/models/`. |
| **Serving Layer** | Apache HBase 2.5.16 (Thrift `:9090`, `happybase`) | Low-latency key-value state in `crypto_scam_radar:symbol_state` (`latest`, `meta`, `baseline` CFs) and reverse-timestamp alerts in `crypto_scam_radar:anomaly_events` (`signal`, `source` CFs). |

> **Operational Replay Note:** While historical reprocessing and model training run
> on the **Batch Layer (HDFS)**, Kafka's 7-day retention also allows short-window
> streaming recovery (`--starting-offsets earliest` with a new checkpoint).

## Repository Layout

- [`config/`](config/) — Version-controlled Hadoop, HBase, Kafka, ZooKeeper, Spark, and NiFi configuration files.
- [`infra/`](infra/) — Full stack provisioning guide (`infra/README.md`), service startup/shutdown scripts (`start_stack.sh`, `stop_stack.sh`), and idempotent HDFS/Kafka/HBase setup scripts.
- [`python/`](python/) — CertStream Docker setup and TCP forwarders (`batch_forwarder.py`).
- [`spark/`](spark/) — Speed Layer streaming jobs (`streaming.py`, `certificates_streaming.py`), Batch Layer Parquet/baseline jobs (`batch_curate.py`, `batch_baselines.py`), shared keyword taxonomy (`domain_keywords.py`), HBase clients (`hbase_store.py`), and automated test suite (`spark/tests/`).
- [`project_metadata/`](project_metadata/) — Milestone requirements and LaTeX/PDF reports.

## Getting Started

1. **Provision & configure the Big Data stack (HDFS, ZooKeeper, Kafka, HBase, NiFi, Spark):** see [`infra/README.md`](infra/README.md).
2. **Set up the CertStream VPS forwarder:** see [`python/README.md`](python/README.md).
3. **Run Spark Speed/Batch jobs and unit tests:** see [`spark/README.md`](spark/README.md).
