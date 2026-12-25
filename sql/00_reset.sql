
-- скрипт для очистки clickhouse 

DROP VIEW IF EXISTS data_marts.smart_meter_hourly_mart_view;
DROP TABLE IF EXISTS data_marts.mv_smart_meter_hourly_mart;
DROP TABLE IF EXISTS data_marts.smart_meter_hourly_mart;
DROP DATABASE IF EXISTS data_marts;

DROP TABLE IF EXISTS storage.smart_meter_clean;
DROP DATABASE IF EXISTS storage;

DROP VIEW IF EXISTS staging.smart_meter_valid_view;
DROP VIEW IF EXISTS staging.smart_meter_errors_view;
DROP TABLE IF EXISTS staging.mv_smart_meter_kafka;
DROP TABLE IF EXISTS staging.smart_meter_errors;
DROP TABLE IF EXISTS staging.smart_meter_raw;
DROP TABLE IF EXISTS staging.smart_meter_queue;
DROP DATABASE IF EXISTS staging;

SHOW DATABASES;
