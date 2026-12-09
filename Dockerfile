FROM ubuntu:24.04

ENV DEBIAN_FRONTEND=noninteractive \
    JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    HADOOP_VERSION=3.4.1 \
    HADOOP_HOME=/opt/hadoop-3.4.1 \
    HADOOP_LOG_DIR=/var/log/hadoop \
    HADOOP_HEAPSIZE=512 \
    VIRTUAL_ENV=/opt/venv \
    PATH=/opt/venv/bin:/opt/hadoop-3.4.1/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
        openjdk-17-jre-headless \
        procps \
        python3.12 \
        python3.12-venv \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /opt /var/hadoop /var/log/hadoop \
    && curl -fsSL "https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz" \
        -o /tmp/hadoop.tar.gz \
    && tar -xzf /tmp/hadoop.tar.gz -C /opt \
    && rm /tmp/hadoop.tar.gz \
    && ln -s "${HADOOP_HOME}/etc/hadoop" /etc/hadoop \
    && python3.12 -m venv "${VIRTUAL_ENV}"

ENV HADOOP_CONF_DIR=/etc/hadoop

COPY requirements.txt /tmp/requirements.txt
RUN grep -v '^nvidia-nccl-cu12==' /tmp/requirements.txt > /tmp/requirements-cpu.txt \
    && pip install --no-cache-dir -r /tmp/requirements-cpu.txt \
    && rm /tmp/requirements.txt /tmp/requirements-cpu.txt

RUN pip install --no-cache-dir tabulate==0.10.0

COPY scripts/docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh
RUN sed -i 's/\r$//' /usr/local/bin/docker-entrypoint.sh \
    && chmod 0755 /usr/local/bin/docker-entrypoint.sh \
    && printf '%s\n' \
        '<?xml version="1.0" encoding="UTF-8"?>' \
        '<configuration>' \
        '  <property><name>fs.defaultFS</name><value>hdfs://localhost:9000</value></property>' \
        '  <property><name>hadoop.tmp.dir</name><value>/var/hadoop/tmp</value></property>' \
        '  <property><name>io.file.buffer.size</name><value>131072</value></property>' \
        '</configuration>' > "${HADOOP_CONF_DIR}/core-site.xml" \
    && printf '%s\n' \
        '<?xml version="1.0" encoding="UTF-8"?>' \
        '<configuration>' \
        '  <property><name>dfs.replication</name><value>1</value></property>' \
        '  <property><name>dfs.namenode.name.dir</name><value>file:///var/hadoop/namenode</value></property>' \
        '  <property><name>dfs.datanode.data.dir</name><value>file:///var/hadoop/datanode</value></property>' \
        '  <property><name>dfs.namenode.rpc-bind-host</name><value>0.0.0.0</value></property>' \
        '  <property><name>dfs.namenode.http-bind-host</name><value>0.0.0.0</value></property>' \
        '  <property><name>dfs.namenode.secondary.http-address</name><value>localhost:9868</value></property>' \
        '  <property><name>dfs.webhdfs.enabled</name><value>true</value></property>' \
        '  <property><name>dfs.permissions.enabled</name><value>false</value></property>' \
        '</configuration>' > "${HADOOP_CONF_DIR}/hdfs-site.xml"

WORKDIR /workspace
EXPOSE 9000 9864 9868 9870
ENTRYPOINT ["/usr/local/bin/docker-entrypoint.sh"]
