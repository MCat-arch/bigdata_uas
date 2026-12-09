#!/usr/bin/env bash
# Menjalankan daemon HDFS secara persisten (session baru via setsid, tahan SIGHUP).
set -u

export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export HADOOP_HOME=/opt/hadoop-3.4.1
export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
export HADOOP_HEAPSIZE=512

mkdir -p /var/log/hadoop

is_running() {
  jps -l | grep -q "org.apache.hadoop.hdfs.server.$1"
}

start_one() {
  local cls=$1 log=$2
  if is_running "$cls"; then
    echo "$cls sudah berjalan"
    return
  fi
  setsid nohup "$HADOOP_HOME/bin/hdfs" "$cls" \
    </dev/null >"/var/log/hadoop/$log.log" 2>&1 &
  echo "menjalankan $cls"
}

start_one namenode namenode
start_one datanode datanode
start_one secondarynamenode secondarynamenode

for i in $(seq 1 30); do
  if hdfs dfsadmin -safemode get 2>/dev/null | grep -q OFF; then break; fi
  sleep 2
done
jps -l
