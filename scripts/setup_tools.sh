#!/usr/bin/env bash
# Download Apache Hadoop (standalone mode, for the MapReduce job) and Apache Kafka (KRaft single
# broker, for the streaming layer) into tools/. Resumable (curl -C -), idempotent.
#   bash scripts/setup_tools.sh
set -euo pipefail
cd "$(dirname "$0")/.."
HADOOP_VER=${HADOOP_VER:-3.5.0}
KAFKA_VER=${KAFKA_VER:-4.2.2}
MIRROR=${MIRROR:-https://downloads.apache.org}
ARCHIVE=https://archive.apache.org/dist
mkdir -p tools/dl

fetch() {  # url file
  for i in 1 2 3 4 5; do
    curl -fL -C - --retry 3 -o "$2" "$1" && return 0 || { echo "retry $i"; sleep $((i * 5)); }
  done
  return 1
}

if [ ! -x tools/hadoop/bin/hadoop ]; then
  f=tools/dl/hadoop-${HADOOP_VER}.tar.gz
  fetch "$MIRROR/hadoop/common/hadoop-${HADOOP_VER}/hadoop-${HADOOP_VER}.tar.gz" "$f" ||
    fetch "$ARCHIVE/hadoop/common/hadoop-${HADOOP_VER}/hadoop-${HADOOP_VER}.tar.gz" "$f"
  tar -xzf "$f" -C tools && rm -rf tools/hadoop && mv "tools/hadoop-${HADOOP_VER}" tools/hadoop
fi
if [ ! -x tools/kafka/bin/kafka-server-start.sh ]; then
  f=tools/dl/kafka_2.13-${KAFKA_VER}.tgz
  fetch "$MIRROR/kafka/${KAFKA_VER}/kafka_2.13-${KAFKA_VER}.tgz" "$f" ||
    fetch "$ARCHIVE/kafka/${KAFKA_VER}/kafka_2.13-${KAFKA_VER}.tgz" "$f"
  tar -xzf "$f" -C tools && rm -rf tools/kafka && mv "tools/kafka_2.13-${KAFKA_VER}" tools/kafka
fi
rm -rf tools/dl
echo "Hadoop: $(tools/hadoop/bin/hadoop version 2>/dev/null | head -1)"
ls tools/kafka/libs | grep -m1 '^kafka_2.13'
