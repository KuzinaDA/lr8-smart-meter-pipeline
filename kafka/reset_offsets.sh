#!/usr/bin/env bash
# Сброс смещений группы watcher на конец топика.
# Используется для демонстрации отложенного (deferred) состояния сенсора:
# после сброса LAG=0, новых сообщений нет, сенсор уходит в deferred.
docker compose -f ../clickhouse/docker-compose-clickhouse.yaml exec kafka \
  /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 \
  --group airflow_kafka_watcher_group \
  --topic smart_meter_stream \
  --reset-offsets --to-latest --execute
