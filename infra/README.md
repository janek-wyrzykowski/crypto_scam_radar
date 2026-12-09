# Infrastructure Provisioning & Operations Guide

The Crypto Scam Radar platform runs on a **two-server Lambda Architecture**:

1. **Private Linux Server (`tartaros`):** Ubuntu 24.04.5 LTS, dedicated `data_admin` user, `/opt/bigdata` root hosting Hadoop HDFS 3.3.6, ZooKeeper + Kafka 3.6.1, HBase 2.5.16 (+ Thrift), Apache NiFi 2.12.0, and Apache Spark 3.5.9.
2. **External VPS (`home.pl sp. z o.o.`):** Hosts only the Dockerized `certstream-server-rust` aggregator and `python/batch_forwarder.py` so global CT log ingestion does not compete with the core Big Data stack.

All sanitized Big Data configuration files live under [`config/`](../config/).

---

## 1. Prerequisites (Private Linux Server)

Install both required JDKs (Hadoop/Kafka/HBase/Spark use **Java 11**; NiFi 2.12.0 uses **Java 21**):

```bash
sudo apt-get update
sudo apt-get install -y openjdk-11-jdk openjdk-21-jdk python3-venv curl unzip ssh
```

Create the Big Data root and data directories:

```bash
sudo mkdir -p /opt/bigdata/{hdfs_data/namenode,hdfs_data/datanode,hbase_data/zookeeper}
sudo chown -R data_admin:bigdata /opt/bigdata
```

Ensure passwordless SSH to `localhost` works for `data_admin` (required by `start-dfs.sh`).

---

## 2. Install Big Data Components under `/opt/bigdata`

Download and unpack the exact project versions into `/opt/bigdata/`:

| Component | Version | Target Directory | Config Source in Repo |
| --- | --- | --- | --- |
| Apache Hadoop | `3.3.6` | `/opt/bigdata/hadoop` | `config/hadoop/*` $\rightarrow$ `/opt/bigdata/hadoop/etc/hadoop/` |
| Apache Kafka (Scala 2.13) | `3.6.1` | `/opt/bigdata/kafka` | `config/kafka/*` $\rightarrow$ `/opt/bigdata/kafka/config/` |
| Apache HBase | `2.5.16` | `/opt/bigdata/hbase` | `config/hbase/*` $\rightarrow$ `/opt/bigdata/hbase/conf/` |
| Apache NiFi | `2.12.0` | `/opt/bigdata/nifi` | Flow documented in `config/nifi/README.md` |
| Apache Spark (Hadoop 3) | `3.5.9` | `/opt/bigdata/spark` | `config/spark/*` $\rightarrow$ `/opt/bigdata/spark/conf/` |

Deploy the version-controlled configuration files from the repository root:

```bash
cp config/hadoop/core-site.xml config/hadoop/hdfs-site.xml config/hadoop/hadoop-env.sh \
   /opt/bigdata/hadoop/etc/hadoop/
cp config/kafka/server.properties config/kafka/zookeeper.properties \
   /opt/bigdata/kafka/config/
cp config/hbase/hbase-site.xml config/hbase/hbase-env.sh \
   /opt/bigdata/hbase/conf/
cp config/spark/spark-env.sh config/spark/spark-defaults.conf \
   /opt/bigdata/spark/conf/
```

Format the HDFS NameNode **once** on a fresh server:

```bash
JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64 /opt/bigdata/hadoop/bin/hdfs namenode -format
```

---

## 3. Start Services & Provision Topics, Directories, and Tables

Make the helper scripts executable and start the stack in dependency order (HDFS $\rightarrow$ ZooKeeper $\rightarrow$ Kafka $\rightarrow$ HBase + Thrift $\rightarrow$ NiFi):

```bash
chmod +x infra/*.sh
./infra/start_stack.sh
```

Initialize HDFS directories, Kafka topics, and HBase tables (all idempotent):

```bash
./infra/setup_hdfs_dirs.sh
./infra/create_kafka_topics.sh
HBASE_CONF_DIR=/opt/bigdata/hbase/conf \
  /opt/bigdata/hbase/bin/hbase shell infra/setup_hbase_tables.hbase
```

To stop all services cleanly:

```bash
./infra/stop_stack.sh
```

---

## 4. Provision External CertStream VPS (`home.pl`)

Follow [`python/README.md`](../python/README.md) on the external VPS:
1. Run `ghcr.io/reloading01/certstream-server-rust:latest` on port `8080`.
2. Configure `.env` with `NIFI_SERVER_IP=<tartaros-ip>` and `NIFI_SERVER_PORT=9999`.
3. Start `python/batch_forwarder.py` (batches 500 events or 1.0 s over TCP to NiFi `ListenTCP`).

---

## 5. Run Spark Speed & Batch Jobs

See [`spark/README.md`](../spark/README.md) for Python virtual environment setup, Speed Layer streaming jobs (`streaming.py`, `certificates_streaming.py`), Batch Layer Parquet curation & baselines (`batch_curate.py`, `batch_baselines.py`), and automated unit tests.
