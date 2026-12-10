#!/usr/bin/env bash
# Ordered graceful shutdown for the single-node Big Data stack under /opt/bigdata.
set -euo pipefail

BIGDATA_ROOT="${BIGDATA_ROOT:-/opt/bigdata}"
export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-11-openjdk-amd64}"

echo "[1/5] Stopping Apache NiFi..."
JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 "$BIGDATA_ROOT/nifi/bin/nifi.sh" stop || true

echo "[2/5] Stopping HBase Thrift, RegionServer, and Master..."
export HBASE_CONF_DIR="$BIGDATA_ROOT/hbase/conf"
"$BIGDATA_ROOT/hbase/bin/hbase-daemon.sh" stop thrift || true
"$BIGDATA_ROOT/hbase/bin/stop-hbase.sh" || true

echo "[3/5] Stopping Apache Kafka..."
"$BIGDATA_ROOT/kafka/bin/kafka-server-stop.sh" || true
sleep 3

echo "[4/5] Stopping ZooKeeper..."
"$BIGDATA_ROOT/kafka/bin/zookeeper-server-stop.sh" || true

echo "[5/5] Stopping Hadoop HDFS..."
"$BIGDATA_ROOT/hadoop/sbin/stop-dfs.sh" || true

echo "Shutdown sequence completed."
