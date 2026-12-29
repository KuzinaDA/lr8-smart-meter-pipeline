
-- проверка работоспособности после прогона генератора и рабочего ETL-DAG.

-- 1. Баланс по трём слоям 
SELECT
    (SELECT count() FROM staging.smart_meter_raw) AS raw_total,
    (SELECT count() FROM storage.smart_meter_clean) AS clean_count,
    (SELECT count() FROM staging.smart_meter_errors) AS errors_count,
    (SELECT count() FROM storage.smart_meter_clean) +
    (SELECT count() FROM staging.smart_meter_errors) AS sum_loaded;

-- 2. Распределение ошибок по типам
SELECT
    error_reason,
    count() AS error_count,
    round(count() * 100.0 / (SELECT count() FROM staging.smart_meter_errors), 2) AS pct
FROM staging.smart_meter_errors
GROUP BY error_reason
ORDER BY error_count DESC;

-- 3. Разделение сырых строк на парсинг-ошибки и остальные
SELECT
    if(length(_error) > 0, 'kafka_json_parse_error', 'parsed_ok') AS error_class,
    count() AS cnt
FROM staging.smart_meter_raw
GROUP BY error_class;

-- 4. Агрегаты витрины через finalizeAggregation
SELECT
    hour,
    disco,
    tariff_band,
    finalizeAggregation(events_cnt) AS events_cnt,
    finalizeAggregation(consumption_sum) AS consumption_sum,
    finalizeAggregation(consumption_avg) AS consumption_avg
FROM data_marts.smart_meter_hourly_mart
ORDER BY hour, disco, tariff_band
LIMIT 10;

-- 5. То же через представление-обёртку с -Merge
SELECT * FROM data_marts.smart_meter_hourly_mart_view LIMIT 10;
