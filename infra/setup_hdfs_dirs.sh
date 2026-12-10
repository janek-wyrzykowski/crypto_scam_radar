#!/usr/bin/env bash
# Provision HDFS directory hierarchy for raw archives, curated Parquet, models, and checkpoints.
set -euo pipefail

HDFS_BIN="${HADOOP_HOME:-/opt/bigdata/hadoop}/bin/hdfs"

"$HDFS_BIN" dfs -mkdir -p \
  /data/raw/crypto-market \
  /data/raw/cyber-certs \
  /data/curated/crypto-market \
  /data/curated/cyber-certs \
  /data/curated/symbol-baselines \
  /models \
  /spark/checkpoints \
  /hbase

"$HDFS_BIN" dfs -ls / /data /data/raw /data/curated
