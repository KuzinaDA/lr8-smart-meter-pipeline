-- создание баз данных
CREATE DATABASE IF NOT EXISTS staging;
CREATE DATABASE IF NOT EXISTS storage;
CREATE DATABASE IF NOT EXISTS data_marts;


-- 4.1. Слой staging (Сырой слой и карантин ошибок)
-- 1. Таблица-очередь на движке ENGINE = Kafka (staging.<dataset>_queue)
CREATE TABLE staging.smart_meter_queue
(
    meter_id        Nullable(String),
    disco           Nullable(String),
    feeder_id       Nullable(String),
    timestamp       Nullable(String),
    consumption_kwh Nullable(String),
    voltage_v       Nullable(String),
    current_a       Nullable(String),
    power_factor    Nullable(String),
    tariff_band     Nullable(String),
    prepaid         Nullable(String),
    price_ngn_kwh   Nullable(String)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'smart_meter_stream',
    kafka_group_name = 'clickhouse_smart_meter_group',
    kafka_format = 'JSONEachRow',
    kafka_handle_error_mode = 'stream';


-- 2. Таблица хранения сырых данных (staging.<dataset>_raw, ENGINE = MergeTree)
CREATE TABLE staging.smart_meter_raw
(
    meter_id           Nullable(String),
    disco              Nullable(String),
    feeder_id          Nullable(String),
    timestamp          Nullable(String),
    consumption_kwh    Nullable(String),
    voltage_v          Nullable(String),
    current_a          Nullable(String),
    power_factor       Nullable(String),
    tariff_band        Nullable(String),
    prepaid            Nullable(String),
    price_ngn_kwh      Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    _topic             LowCardinality(String),
    _partition         UInt64,
    _offset            UInt64,
    _error             Nullable(String),
    _raw_message       Nullable(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, _partition, _offset)
TTL toDateTime(record_inserted_at) + INTERVAL 30 DAY DELETE;


-- 3. Реактивное представление MATERIALIZED VIEW (staging.mv_<dataset>_kafka)
CREATE MATERIALIZED VIEW staging.mv_smart_meter_kafka
TO staging.smart_meter_raw
AS
SELECT
    meter_id,
    disco,
    feeder_id,
    timestamp,
    consumption_kwh,
    voltage_v,
    current_a,
    power_factor,
    tariff_band,
    prepaid,
    price_ngn_kwh,
    toNullable(_timestamp_ms) AS _message_timestamp,
    now64(3, 'Europe/Moscow') AS record_inserted_at,
    _topic,
    _partition,
    _offset,
    _error,
    _raw_message
FROM staging.smart_meter_queue;


-- 4. Таблица карантина отбракованных записей (staging.<dataset>_errors, ENGINE = MergeTree)
CREATE TABLE staging.smart_meter_errors
(
    meter_id               Nullable(String),
    disco                  Nullable(String),
    feeder_id              Nullable(String),
    timestamp              Nullable(String),
    consumption_kwh        Nullable(String),
    voltage_v              Nullable(String),
    current_a              Nullable(String),
    power_factor           Nullable(String),
    tariff_band            Nullable(String),
    prepaid                Nullable(String),
    price_ngn_kwh          Nullable(String),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at     DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    _topic                 LowCardinality(String),
    _partition             UInt64,
    _offset                UInt64,
    _error                 Nullable(String),
    _raw_message           Nullable(String),
    error_reason           LowCardinality(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, error_reason)
TTL toDateTime(record_inserted_at) + INTERVAL 90 DAY DELETE;


-- 5. Представление валидных строк с явными типами выходных полей
-- meter_id: String, disco: Enum8, feeder_id: String, timestamp: DateTime,
-- consumption_kwh: Decimal(10,3), voltage_v: Float64, current_a: Float64,
-- power_factor: Float64, tariff_band: Enum8, prepaid: Bool, price_ngn_kwh: Decimal(18,2),
-- raw_record_inserted_at: DateTime64
CREATE VIEW staging.smart_meter_valid_view AS
SELECT
    r.meter_id AS meter_id,
    CAST(r.disco AS Enum8('Abuja' = 1, 'Benin' = 2, 'Eko' = 3, 'Enugu' = 4, 'Ibadan' = 5, 'Ikeja' = 6, 'Jos' = 7, 'Kaduna' = 8, 'Kano' = 9, 'Port Harcourt' = 10)) AS disco,
    r.feeder_id AS feeder_id,
    toDateTime(r.timestamp, 'Europe/Moscow') AS timestamp,
    CAST(r.consumption_kwh AS Decimal(10, 3)) AS consumption_kwh,
    toFloat64(r.voltage_v) AS voltage_v,
    toFloat64(r.current_a) AS current_a,
    toFloat64(r.power_factor) AS power_factor,
    CAST(r.tariff_band AS Enum8('A' = 1, 'B' = 2, 'C' = 3, 'D' = 4, 'E' = 5)) AS tariff_band,
    r.prepaid = 'True' AS prepaid,
    CAST(r.price_ngn_kwh AS Decimal(18, 2)) AS price_ngn_kwh,
    r.record_inserted_at AS raw_record_inserted_at
FROM staging.smart_meter_raw AS r
WHERE length(r._error) = 0
  AND r.meter_id IS NOT NULL
  AND r.meter_id != ''
  AND parseDateTimeBestEffortOrNull(r.timestamp) IS NOT NULL
  AND toDecimal64OrNull(r.consumption_kwh, 3) IS NOT NULL
  AND toDecimal64OrNull(r.consumption_kwh, 3) >= 0
  AND toFloat64OrNull(r.voltage_v) IS NOT NULL
  AND toFloat64OrNull(r.voltage_v) BETWEEN 100 AND 300
  AND toFloat64OrNull(r.current_a) IS NOT NULL
  AND toFloat64OrNull(r.current_a) >= 0
  AND toFloat64OrNull(r.power_factor) IS NOT NULL
  AND toFloat64OrNull(r.power_factor) BETWEEN 0 AND 1
  AND ifNull(r.tariff_band, '') IN ('A', 'B', 'C', 'D', 'E')
  AND ifNull(r.price_ngn_kwh, '') != ''
  AND toDecimal64OrNull(r.price_ngn_kwh, 2) IS NOT NULL
  AND toDecimal64OrNull(r.price_ngn_kwh, 2) >= 0
  AND ifNull(r.disco, '') IN ('Abuja', 'Benin', 'Eko', 'Enugu', 'Ibadan', 'Ikeja', 'Jos', 'Kaduna', 'Kano', 'Port Harcourt')
  AND ifNull(r.prepaid, '') IN ('True', 'False');


-- Представление ошибочных строк с явными типами выходных полей
-- meter_id: String, disco: String, feeder_id: String, timestamp: String,
-- consumption_kwh: String, voltage_v: String, current_a: String, power_factor: String,
-- tariff_band: String, prepaid: String, price_ngn_kwh: String,
-- raw_record_inserted_at: DateTime64, _topic: String, _partition: UInt64,
-- _offset: UInt64, _error: String, _raw_message: String, error_reason: String
CREATE VIEW staging.smart_meter_errors_view AS
SELECT
    r.meter_id AS meter_id,
    r.disco AS disco,
    r.feeder_id AS feeder_id,
    r.timestamp AS timestamp,
    r.consumption_kwh AS consumption_kwh,
    r.voltage_v AS voltage_v,
    r.current_a AS current_a,
    r.power_factor AS power_factor,
    r.tariff_band AS tariff_band,
    r.prepaid AS prepaid,
    r.price_ngn_kwh AS price_ngn_kwh,
    r.record_inserted_at AS raw_record_inserted_at,
    r._topic AS _topic,
    r._partition AS _partition,
    r._offset AS _offset,
    r._error AS _error,
    r._raw_message AS _raw_message,
    multiIf(
        length(r._error) > 0, 'kafka_json_parse_error',
        r.meter_id IS NULL OR r.meter_id = '', 'invalid_meter_id',
        parseDateTimeBestEffortOrNull(r.timestamp) IS NULL, 'invalid_timestamp',
        toDecimal64OrNull(r.consumption_kwh, 3) IS NULL OR toDecimal64OrNull(r.consumption_kwh, 3) < 0, 'invalid_consumption',
        toFloat64OrNull(r.voltage_v) IS NULL OR toFloat64OrNull(r.voltage_v) NOT BETWEEN 100 AND 300, 'invalid_voltage',
        toFloat64OrNull(r.current_a) IS NULL OR toFloat64OrNull(r.current_a) < 0, 'invalid_current',
        toFloat64OrNull(r.power_factor) IS NULL OR toFloat64OrNull(r.power_factor) NOT BETWEEN 0 AND 1, 'invalid_power_factor',
        ifNull(r.tariff_band, '') NOT IN ('A', 'B', 'C', 'D', 'E'), 'invalid_tariff_band',
        ifNull(r.price_ngn_kwh, '') = '' OR toDecimal64OrNull(r.price_ngn_kwh, 2) IS NULL OR toDecimal64OrNull(r.price_ngn_kwh, 2) < 0, 'invalid_price',
        ifNull(r.disco, '') NOT IN ('Abuja', 'Benin', 'Eko', 'Enugu', 'Ibadan', 'Ikeja', 'Jos', 'Kaduna', 'Kano', 'Port Harcourt'), 'invalid_disco',
        ifNull(r.prepaid, '') NOT IN ('True', 'False'), 'invalid_prepaid',
        'unknown_error'
    ) AS error_reason
FROM staging.smart_meter_raw AS r
WHERE NOT (
        length(r._error) = 0
    AND r.meter_id IS NOT NULL
    AND r.meter_id != ''
    AND parseDateTimeBestEffortOrNull(r.timestamp) IS NOT NULL
    AND toDecimal64OrNull(r.consumption_kwh, 3) IS NOT NULL
    AND toDecimal64OrNull(r.consumption_kwh, 3) >= 0
    AND toFloat64OrNull(r.voltage_v) IS NOT NULL
    AND toFloat64OrNull(r.voltage_v) BETWEEN 100 AND 300
    AND toFloat64OrNull(r.current_a) IS NOT NULL
    AND toFloat64OrNull(r.current_a) >= 0
    AND toFloat64OrNull(r.power_factor) IS NOT NULL
    AND toFloat64OrNull(r.power_factor) BETWEEN 0 AND 1
    AND ifNull(r.tariff_band, '') IN ('A', 'B', 'C', 'D', 'E')
    AND ifNull(r.price_ngn_kwh, '') != ''
    AND toDecimal64OrNull(r.price_ngn_kwh, 2) IS NOT NULL
    AND toDecimal64OrNull(r.price_ngn_kwh, 2) >= 0
    AND ifNull(r.disco, '') IN ('Abuja', 'Benin', 'Eko', 'Enugu', 'Ibadan', 'Ikeja', 'Jos', 'Kaduna', 'Kano', 'Port Harcourt')
    AND ifNull(r.prepaid, '') IN ('True', 'False')
  );


-- 4.2. Слой storage (Основной слой очищенных и типизированных данных)
CREATE TABLE storage.smart_meter_clean
(
    meter_id               String,
    disco                  Enum8('Abuja' = 1, 'Benin' = 2, 'Eko' = 3, 'Enugu' = 4, 'Ibadan' = 5, 'Ikeja' = 6, 'Jos' = 7, 'Kaduna' = 8, 'Kano' = 9, 'Port Harcourt' = 10),
    feeder_id              LowCardinality(String),
    timestamp              DateTime('Europe/Moscow'),
    consumption_kwh        Decimal(10, 3),
    voltage_v              Float64,
    current_a              Float64,
    power_factor           Float64,
    tariff_band            Enum8('A' = 1, 'B' = 2, 'C' = 3, 'D' = 4, 'E' = 5),
    prepaid                Bool,
    price_ngn_kwh          Decimal(18, 2),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at     DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    INDEX idx_tariff_band tariff_band TYPE set(10) GRANULARITY 1,
    INDEX idx_raw_inserted raw_record_inserted_at TYPE minmax GRANULARITY 1,
    PROJECTION proj_meter_time (SELECT meter_id, timestamp, consumption_kwh ORDER BY meter_id, timestamp)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(timestamp)
ORDER BY (disco, tariff_band, timestamp);


-- Скип-индекс для таблицы ошибок
ALTER TABLE staging.smart_meter_errors
    ADD INDEX idx_err_raw_inserted raw_record_inserted_at TYPE minmax GRANULARITY 1,
    ADD INDEX idx_err_reason error_reason TYPE set(20) GRANULARITY 1;


-- 4.3. Слой data_marts (Слой аналитических витрин)
-- Таблица витрины AggregatingMergeTree почасовых агрегатов
-- hour: DateTime, disco: Enum8, tariff_band: Enum8,
-- events_cnt: AggregateFunction(count), consumption_sum: AggregateFunction(sum, Float64),
-- consumption_avg: AggregateFunction(avg, Float64), consumption_min: AggregateFunction(min, Float64),
-- consumption_max: AggregateFunction(max, Float64), consumption_p95: AggregateFunction(quantileTDigest(0.95), Float64)
CREATE TABLE data_marts.smart_meter_hourly_mart
(
    hour            DateTime('Europe/Moscow'),
    disco           Enum8('Abuja' = 1, 'Benin' = 2, 'Eko' = 3, 'Enugu' = 4, 'Ibadan' = 5, 'Ikeja' = 6, 'Jos' = 7, 'Kaduna' = 8, 'Kano' = 9, 'Port Harcourt' = 10),
    tariff_band     Enum8('A' = 1, 'B' = 2, 'C' = 3, 'D' = 4, 'E' = 5),
    events_cnt      AggregateFunction(count),
    consumption_sum AggregateFunction(sum, Float64),
    consumption_avg AggregateFunction(avg, Float64),
    consumption_min AggregateFunction(min, Float64),
    consumption_max AggregateFunction(max, Float64),
    consumption_p95 AggregateFunction(quantileTDigest(0.95), Float64)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(hour)
ORDER BY (hour, disco, tariff_band);


-- Материализованное представление для инкрементального пересчёта витрины
-- hour: DateTime, disco: Enum8, tariff_band: Enum8,
-- events_cnt: AggregateFunction(count), consumption_sum: AggregateFunction(sum, Float64),
-- consumption_avg: AggregateFunction(avg, Float64), consumption_min: AggregateFunction(min, Float64),
-- consumption_max: AggregateFunction(max, Float64), consumption_p95: AggregateFunction(quantileTDigest(0.95), Float64)
CREATE MATERIALIZED VIEW data_marts.mv_smart_meter_hourly_mart
TO data_marts.smart_meter_hourly_mart
AS
SELECT
    toStartOfHour(timestamp) AS hour,
    disco,
    tariff_band,
    countState() AS events_cnt,
    sumState(toFloat64(consumption_kwh)) AS consumption_sum,
    avgState(toFloat64(consumption_kwh)) AS consumption_avg,
    minState(toFloat64(consumption_kwh)) AS consumption_min,
    maxState(toFloat64(consumption_kwh)) AS consumption_max,
    quantileTDigestState(0.95)(toFloat64(consumption_kwh)) AS consumption_p95
FROM storage.smart_meter_clean
GROUP BY hour, disco, tariff_band;


-- Представление для бизнес-пользователей с раскрытием состояний
-- hour: DateTime, disco: Enum8, tariff_band: Enum8,
-- events_cnt: UInt64, consumption_sum: Float64, consumption_avg: Float64,
-- consumption_min: Float64, consumption_max: Float64, consumption_p95: Float64
CREATE VIEW data_marts.smart_meter_hourly_mart_view
AS
SELECT
    hour,
    disco,
    tariff_band,
    countMerge(events_cnt) AS events_cnt,
    sumMerge(consumption_sum) AS consumption_sum,
    avgMerge(consumption_avg) AS consumption_avg,
    minMerge(consumption_min) AS consumption_min,
    maxMerge(consumption_max) AS consumption_max,
    quantileTDigestMerge(0.95)(consumption_p95) AS consumption_p95
FROM data_marts.smart_meter_hourly_mart
GROUP BY hour, disco, tariff_band;


-- Пересоздание вьюх с параметрами inserted_at_start и inserted_at_end
-- для фильтрации по диапазону дат без чтения всей таблицы

DROP VIEW IF EXISTS staging.smart_meter_valid_view;
DROP VIEW IF EXISTS staging.smart_meter_errors_view;

-- Представление валидных строк с параметрами фильтрации по диапазону дат
CREATE VIEW staging.smart_meter_valid_view AS
SELECT
    r.meter_id AS meter_id,
    CAST(r.disco AS Enum8('Abuja' = 1, 'Benin' = 2, 'Eko' = 3, 'Enugu' = 4, 'Ibadan' = 5, 'Ikeja' = 6, 'Jos' = 7, 'Kaduna' = 8, 'Kano' = 9, 'Port Harcourt' = 10)) AS disco,
    r.feeder_id AS feeder_id,
    toDateTime(r.timestamp, 'Europe/Moscow') AS timestamp,
    CAST(r.consumption_kwh AS Decimal(10, 3)) AS consumption_kwh,
    toFloat64(r.voltage_v) AS voltage_v,
    toFloat64(r.current_a) AS current_a,
    toFloat64(r.power_factor) AS power_factor,
    CAST(r.tariff_band AS Enum8('A' = 1, 'B' = 2, 'C' = 3, 'D' = 4, 'E' = 5)) AS tariff_band,
    r.prepaid = 'True' AS prepaid,
    CAST(r.price_ngn_kwh AS Decimal(18, 2)) AS price_ngn_kwh,
    r.record_inserted_at AS raw_record_inserted_at
FROM staging.smart_meter_raw AS r
WHERE r.record_inserted_at >= {inserted_at_start:DateTime64}
  AND r.record_inserted_at < {inserted_at_end:DateTime64}
  AND length(r._error) = 0
  AND r.meter_id IS NOT NULL
  AND r.meter_id != ''
  AND parseDateTimeBestEffortOrNull(r.timestamp) IS NOT NULL
  AND toDecimal64OrNull(r.consumption_kwh, 3) IS NOT NULL
  AND toDecimal64OrNull(r.consumption_kwh, 3) >= 0
  AND toFloat64OrNull(r.voltage_v) IS NOT NULL
  AND toFloat64OrNull(r.voltage_v) BETWEEN 100 AND 300
  AND toFloat64OrNull(r.current_a) IS NOT NULL
  AND toFloat64OrNull(r.current_a) >= 0
  AND toFloat64OrNull(r.power_factor) IS NOT NULL
  AND toFloat64OrNull(r.power_factor) BETWEEN 0 AND 1
  AND ifNull(r.tariff_band, '') IN ('A', 'B', 'C', 'D', 'E')
  AND ifNull(r.price_ngn_kwh, '') != ''
  AND toDecimal64OrNull(r.price_ngn_kwh, 2) IS NOT NULL
  AND toDecimal64OrNull(r.price_ngn_kwh, 2) >= 0
  AND ifNull(r.disco, '') IN ('Abuja', 'Benin', 'Eko', 'Enugu', 'Ibadan', 'Ikeja', 'Jos', 'Kaduna', 'Kano', 'Port Harcourt')
  AND ifNull(r.prepaid, '') IN ('True', 'False');


-- Представление ошибочных строк с параметрами фильтрации по диапазону дат
CREATE VIEW staging.smart_meter_errors_view AS
SELECT
    r.meter_id AS meter_id,
    r.disco AS disco,
    r.feeder_id AS feeder_id,
    r.timestamp AS timestamp,
    r.consumption_kwh AS consumption_kwh,
    r.voltage_v AS voltage_v,
    r.current_a AS current_a,
    r.power_factor AS power_factor,
    r.tariff_band AS tariff_band,
    r.prepaid AS prepaid,
    r.price_ngn_kwh AS price_ngn_kwh,
    r.record_inserted_at AS raw_record_inserted_at,
    r._topic AS _topic,
    r._partition AS _partition,
    r._offset AS _offset,
    r._error AS _error,
    r._raw_message AS _raw_message,
    multiIf(
        length(r._error) > 0, 'kafka_json_parse_error',
        r.meter_id IS NULL OR r.meter_id = '', 'invalid_meter_id',
        parseDateTimeBestEffortOrNull(r.timestamp) IS NULL, 'invalid_timestamp',
        toDecimal64OrNull(r.consumption_kwh, 3) IS NULL OR toDecimal64OrNull(r.consumption_kwh, 3) < 0, 'invalid_consumption',
        toFloat64OrNull(r.voltage_v) IS NULL OR toFloat64OrNull(r.voltage_v) NOT BETWEEN 100 AND 300, 'invalid_voltage',
        toFloat64OrNull(r.current_a) IS NULL OR toFloat64OrNull(r.current_a) < 0, 'invalid_current',
        toFloat64OrNull(r.power_factor) IS NULL OR toFloat64OrNull(r.power_factor) NOT BETWEEN 0 AND 1, 'invalid_power_factor',
        ifNull(r.tariff_band, '') NOT IN ('A', 'B', 'C', 'D', 'E'), 'invalid_tariff_band',
        ifNull(r.price_ngn_kwh, '') = '' OR toDecimal64OrNull(r.price_ngn_kwh, 2) IS NULL OR toDecimal64OrNull(r.price_ngn_kwh, 2) < 0, 'invalid_price',
        ifNull(r.disco, '') NOT IN ('Abuja', 'Benin', 'Eko', 'Enugu', 'Ibadan', 'Ikeja', 'Jos', 'Kaduna', 'Kano', 'Port Harcourt'), 'invalid_disco',
        ifNull(r.prepaid, '') NOT IN ('True', 'False'), 'invalid_prepaid',
        'unknown_error'
    ) AS error_reason
FROM staging.smart_meter_raw AS r
WHERE r.record_inserted_at >= {inserted_at_start:DateTime64}
  AND r.record_inserted_at < {inserted_at_end:DateTime64}
  AND NOT (
        length(r._error) = 0
    AND r.meter_id IS NOT NULL
    AND r.meter_id != ''
    AND parseDateTimeBestEffortOrNull(r.timestamp) IS NOT NULL
    AND toDecimal64OrNull(r.consumption_kwh, 3) IS NOT NULL
    AND toDecimal64OrNull(r.consumption_kwh, 3) >= 0
    AND toFloat64OrNull(r.voltage_v) IS NOT NULL
    AND toFloat64OrNull(r.voltage_v) BETWEEN 100 AND 300
    AND toFloat64OrNull(r.current_a) IS NOT NULL
    AND toFloat64OrNull(r.current_a) >= 0
    AND toFloat64OrNull(r.power_factor) IS NOT NULL
    AND toFloat64OrNull(r.power_factor) BETWEEN 0 AND 1
    AND ifNull(r.tariff_band, '') IN ('A', 'B', 'C', 'D', 'E')
    AND ifNull(r.price_ngn_kwh, '') != ''
    AND toDecimal64OrNull(r.price_ngn_kwh, 2) IS NOT NULL
    AND toDecimal64OrNull(r.price_ngn_kwh, 2) >= 0
    AND ifNull(r.disco, '') IN ('Abuja', 'Benin', 'Eko', 'Enugu', 'Ibadan', 'Ikeja', 'Jos', 'Kaduna', 'Kano', 'Port Harcourt')
    AND ifNull(r.prepaid, '') IN ('True', 'False')
  );
