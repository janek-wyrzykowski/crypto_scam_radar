#!/usr/bin/env bash
# Ordered startup for the single-node Big Data stack under /opt/bigdata.
set -euo pipefail

BIGDATA_ROOT="${BIGDATA_ROOT:-/opt/bigdata}"
export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-11-openjdk-amd64}"

echo "[1/5] Starting Hadoop HDFS..."
"$BIGDATA_ROOT/hadoop/sbin/start-dfs.sh"

echo "[2/5] Starting shared ZooKeeper (port 2181)..."
"$BIGDATA_ROOT/kafka/bin/zookeeper-server-start.sh" -daemon \
  "$BIGDATA_ROOT/kafka/config/zookeeper.properties"
sleep 3

echo "[3/5] Starting Apache Kafka (port 9092)..."
"$BIGDATA_ROOT/kafka/bin/kafka-server-start.sh" -daemon \
  "$BIGDATA_ROOT/kafka/config/server.properties"
sleep 5

echo "[4/5] Starting Apache HBase Master, RegionServer, and Thrift (port 9090)..."
export HBASE_CONF_DIR="$BIGDATA_ROOT/hbase/conf"
"$BIGDATA_ROOT/hbase/bin/start-hbase.sh"
"$BIGDATA_ROOT/hbase/bin/hbase-daemon.sh" start thrift -b 127.0.0.1 -p 9090

echo "[5/5] Starting Apache NiFi (Java 21)..."
JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 "$BIGDATA_ROOT/nifi/bin/nifi.sh" start

echo "All core services started. Run Spark streaming/batch jobs separately per spark/README.md."
