#!/usr/bin/env bash
# Single-node Apache Kafka in KRaft mode (no ZooKeeper) for the streaming layer.
#   bash scripts/kafka.sh start | stop | topics
# Uses tools/kafka from scripts/setup_tools.sh; logs and data go to data/kafka/.
# (docker-compose.yml offers the same broker as a container.)
set -euo pipefail
cd "$(dirname "$0")/.."
K=tools/kafka; D=$PWD/data/kafka
export KAFKA_HEAP_OPTS=${KAFKA_HEAP_OPTS:--Xmx768m -Xms256m}
case "${1:-start}" in
  start)
    mkdir -p "$D"
    sed "s|^log.dirs=.*|log.dirs=$D/logs|" $K/config/server.properties > "$D/server.properties"
    if [ ! -f "$D/logs/meta.properties" ]; then
      $K/bin/kafka-storage.sh format --standalone -t "$($K/bin/kafka-storage.sh random-uuid)" -c "$D/server.properties"
    fi
    nohup $K/bin/kafka-server-start.sh "$D/server.properties" > "$D/server.log" 2>&1 &
    for i in $(seq 1 60); do
      $K/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list >/dev/null 2>&1 && break; sleep 1
    done
    for t in traffic_speed crash_reports; do
      $K/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic $t \
        --partitions 3 --replication-factor 1
    done
    echo "Kafka up on localhost:9092";;
  topics) $K/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe;;
  stop) $K/bin/kafka-server-stop.sh || true;;
esac
