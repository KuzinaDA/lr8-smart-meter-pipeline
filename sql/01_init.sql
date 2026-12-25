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
-- таблица хранит все сообщения из Kafka для последующей обработки ETL-DAG.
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
-- материализованное представление для перекладки из Kafka в raw с добавлением метаданных
-- триггер срабатывает при каждой вставке в staging.smart_meter_queue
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
-- таблица хранит записи, не прошедшиепроверку качества данных, с классификацией причины ошибки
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


--DROP VIEW IF EXISTS staging.smart_meter_valid_view;
--DROP VIEW IF EXISTS staging.smart_meter_errors_view;
-- 5. Представления (staging.<dataset>_valid_view и staging.<dataset>_errors_view):
--  представление валидных строк. Фильтрация и приведение типов для записей, прошедших проверку качества данных
-- используется etl-dag для загрузки в storage.smart_meter_clean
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


-- представление ошибочных строк. классификация причин отбраковки записей с помощбю multiIf
-- испоьзуется etl-dag для загрузки в stagging.smart_meter_errors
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
-- 1. основная таблица фактов с проекцией. 
-- хранение валидных записей со строгими типами данных для последующего использования в витринах и аналитических запросах
-- Индексы: 1) idx_tariff_band: Skip Index типа set(10) для ускорения фильтрации по тарифной зоне (гранулярность 1).
-- 2) idx_raw_inserted: Skip Index типа minmax для ускорения фильтрации по водяному знаку (гранулярность 1).
-- Проекция: proj_meter_time — предварительная агрегация по (meter_id, timestamp)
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


-- 2. скип-индекс для таблицы ошибок
-- ускорение фильтрации по водяному знаку и типу ошибки
ALTER TABLE staging.smart_meter_errors
    ADD INDEX idx_err_raw_inserted raw_record_inserted_at TYPE minmax GRANULARITY 1,
    ADD INDEX idx_err_reason error_reason TYPE set(20) GRANULARITY 1;

SHOW CREATE TABLE staging.smart_meter_errors;
SHOW CREATE TABLE storage.smart_meter_clean;



-- 4.3. Слой data_marts (Слой аналитических витрин)
-- 1. Таблица витрины AggregatingMergeTree почасовых агрегатов
-- хранение промежуточных состояний агрегатных функций для инкрементального пересчёта при вставке новых данных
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


-- 2. Реактивное представление с состояниями агрегатов
-- материализованное представление для инкрементального пересчёта витрины
-- автоматический пересчёт агрегатов при вставке новых данных в storage.smart_meter_clean. Использует State-функции для создания промежуточных состояний агрегатов.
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


-- 3. Представление для бизнес-пользователей с раскрытием состояний
-- Раскрытие состояний агрегатов в готовые значения с помощью merge-функций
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

SHOW TABLES FROM data_marts;


-- 5.2. и 5.3.
-- проверка количества строк в таблицах после запуска дагов
SELECT count() FROM storage.smart_meter_clean;
SELECT count() FROM staging.smart_meter_errors;
SELECT count() FROM staging.smart_meter_raw;

-- удаление строк из таблиц
TRUNCATE TABLE storage.smart_meter_clean;
TRUNCATE TABLE staging.smart_meter_errors;
TRUNCATE table  staging.smart_meter_raw;

-- удаление строк из витрины
TRUNCATE TABLE data_marts.smart_meter_hourly_mart;

-- структура витрины
DESCRIBE TABLE data_marts.smart_meter_hourly_mart;

SELECT 
    hour,
    disco,
    tariff_band,
    finalizeAggregation(events_cnt) AS events_cnt,
    finalizeAggregation(consumption_sum) AS consumption_sum,
    finalizeAggregation(consumption_avg) AS consumption_avg,
    finalizeAggregation(consumption_min) AS consumption_min,
    finalizeAggregation(consumption_max) AS consumption_max,
    finalizeAggregation(consumption_p95) AS consumption_p95
FROM data_marts.smart_meter_hourly_mart
LIMIT 5;

-- количество строк в витрине
OPTIMIZE TABLE data_marts.smart_meter_hourly_mart FINAL;
SELECT count() FROM data_marts.smart_meter_hourly_mart;
