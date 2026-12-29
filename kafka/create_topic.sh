#!/usr/bin/env bash
# Создание топика smart_meter_stream: 3 партиции, фактор репликации 1
docker compose -f ../clickhouse/docker-compose-clickhouse.yaml exec kafka \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --create --topic smart_meter_stream \
  --partitions 3 --replication-factor 1
