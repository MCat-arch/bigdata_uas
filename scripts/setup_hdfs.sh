#!/usr/bin/env bash
# Setup HDFS pseudo-distributed untuk proyek NYC Property XGBoost.
# Idempoten: aman dijalankan ulang; format NameNode hanya bila metadata belum ada.
set -euo pipefail

export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export HADOOP_HOME=/opt/hadoop-3.4.1
export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
export PATH=$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PATH
export HADOOP_HEAPSIZE=512

DATA_ROOT=/var/hadoop
NN_DIR=$DATA_ROOT/namenode
DN_DIR=$DATA_ROOT/datanode
TMP_DIR=$DATA_ROOT/tmp

mkdir -p "$NN_DIR" "$DN_DIR" "$TMP_DIR"

cat > "$HADOOP_CONF_DIR/core-site.xml" <<'XML'
<?xml version="1.0" encoding="UTF-8"?>
<configuration>
  <property><name>fs.defaultFS</name><value>hdfs://localhost:9000</value></property>
  <property><name>hadoop.tmp.dir</name><value>/var/hadoop/tmp</value></property>
  <property><name>io.file.buffer.size</name><value>131072</value></property>
</configuration>
XML

cat > "$HADOOP_CONF_DIR/hdfs-site.xml" <<'XML'
<?xml version="1.0" encoding="UTF-8"?>
<configuration>
  <property><name>dfs.replication</name><value>1</value></property>
  <property><name>dfs.namenode.name.dir</name><value>file:///var/hadoop/namenode</value></property>
  <property><name>dfs.datanode.data.dir</name><value>file:///var/hadoop/datanode</value></property>
  <property><name>dfs.namenode.secondary.http-address</name><value>localhost:9868</value></property>
  <property><name>dfs.webhdfs.enabled</name><value>true</value></property>
  <property><name>dfs.permissions.enabled</name><value>false</value></property>
</configuration>
XML

if [ ! -f "$NN_DIR/current/VERSION" ]; then
  echo "== Format NameNode (inisialisasi pertama) =="
  hdfs namenode -format -nonInteractive
else
  echo "== NameNode sudah diformat, lewati format =="
fi

start_daemon() {
  local name=$1
  if jps -l | grep -q "$name"; then
    echo "$name sudah berjalan"
  else
    hdfs --daemon start "$name"
  fi
}

start_daemon namenode
start_daemon datanode
start_daemon secondarynamenode

echo "== Menunggu NameNode keluar dari safe mode =="
for i in $(seq 1 30); do
  if hdfs dfsadmin -safemode get 2>/dev/null | grep -q OFF; then break; fi
  sleep 2
done

jps -l
hdfs dfsadmin -report | head -n 20
