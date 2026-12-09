#!/usr/bin/env bash
set -euo pipefail

export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-17-openjdk-amd64}"
export HADOOP_HOME="${HADOOP_HOME:-/opt/hadoop-3.4.1}"
export HADOOP_CONF_DIR="${HADOOP_CONF_DIR:-/etc/hadoop}"
export PATH="$HADOOP_HOME/bin:$PATH"

mkdir -p /var/hadoop/namenode /var/hadoop/datanode /var/hadoop/tmp "$HADOOP_LOG_DIR"

if [[ ! -f /var/hadoop/namenode/current/VERSION ]]; then
  echo "Formatting the Docker HDFS NameNode for its first run"
  hdfs namenode -format -nonInteractive
fi

hdfs --daemon start namenode
hdfs --daemon start datanode
hdfs --daemon start secondarynamenode

ready=false
for _ in $(seq 1 60); do
  if hdfs dfsadmin -safemode get 2>/dev/null | grep -q "Safe mode is OFF"; then
    ready=true
    break
  fi
  sleep 2
done

if [[ "$ready" != true ]]; then
  echo "HDFS did not leave safe mode before the startup timeout" >&2
  cat "$HADOOP_LOG_DIR"/* 2>/dev/null || true
  exit 1
fi

hdfs dfs -mkdir -p /nyc-property/raw/property_sales /nyc-property/raw/pluto
hdfs dfs -mkdir -p /nyc-property/staging /nyc-property/processed /nyc-property/analytics

if [[ -f /workspace/data/raw/property_sales_2025_raw.csv ]] \
    && ! hdfs dfs -test -e /nyc-property/raw/property_sales/sales_2025.csv; then
  hdfs dfs -put /workspace/data/raw/property_sales_2025_raw.csv \
    /nyc-property/raw/property_sales/sales_2025.csv
fi

if [[ -f /workspace/data/raw/pluto_26v2_raw.csv ]] \
    && ! hdfs dfs -test -e /nyc-property/raw/pluto/pluto_26v2.csv; then
  hdfs dfs -put /workspace/data/raw/pluto_26v2_raw.csv \
    /nyc-property/raw/pluto/pluto_26v2.csv
fi

echo "Docker HDFS is ready"
hdfs dfs -ls -h /nyc-property/raw/property_sales /nyc-property/raw/pluto

touch "$HADOOP_LOG_DIR/container.log"
exec tail -F "$HADOOP_LOG_DIR"/*.log
