# ЛР8. Гибридный пайплайн Kafka → ClickHouse → Airflow

## Описание
Гибридный конвейер обработки показаний smart meter:
- Apache Kafka — приём потока данных
- ClickHouse — хранение, очистка, типизация, агрегация
- Apache Airflow — оркестрация ETL через два DAG

Архитектура трёхслойная:
1. `staging` — сырые данные из Kafka + карантин ошибок
2. `storage` — очищенные типизированные данные со Skip Index и Projection
3. `data_marts` — витрина на AggregatingMergeTree с предрассчитанными агрегатами

DAG-и:
- `smart_meter_kafka_watcher_dag` (@continuous, deferrable) — сенсор Kafka, consume микро-батча, trigger рабочего DAG
- `smart_meter_incremental_etl_dag` (без расписания, только по триггеру) — загрузка в clean/errors, проверка баланса через XCom

## Структура репозитория
    lr8-smart-meter-pipeline/
    ├── clickhouse/
    │   ├── docker-compose-clickhouse.yaml
    │   └── sql/
    │       ├── 00_reset.sql
    │       ├── 01_init.sql
    │       └── 02_verify.sql
    ├── airflow/
    │   └── dags/
    │       ├── smart_meter_kafka_watcher_dag.py
    │       ├── smart_meter_incremental_etl_dag.py
    │       └── my_callbacks.py
    ├── kafka/
    ├── generator/
    │   ├── stream_generator.py
    │   └── requirements.txt
    ├── data/
    │   └── nigerian_energy_and_utilities_household_smart_meter.csv
    ├── report/
    │   └── Отчёт.docx
    └── README.md

## Требования
- Ubuntu 22.04/24.04, Docker Engine 24+, Docker Compose v2
- Минимум 8 ГБ RAM (рекомендуется 16 ГБ), ~10 ГБ диска
- Порты: 8080 (Airflow), 8123 (ClickHouse), 9092 (Kafka)

## Развёртывание

### 1. Клонировать репозиторий
    git clone https://github.com/KuzinaDA/lr8-smart-meter-pipeline.git
    cd lr8-smart-meter-pipeline

### 2. Запустить сервисы
    docker compose -f clickhouse/docker-compose-clickhouse.yaml up -d
    docker compose -f clickhouse/docker-compose-clickhouse.yaml ps
Все сервисы должны быть в состоянии `Running`.

### 3. Дождаться инициализации Airflow (2–3 мин)
    docker compose -f clickhouse/docker-compose-clickhouse.yaml logs airflow-webserver | tail -20
Когда появится `Server initialized`, UI доступен на `http://localhost:8080`. Логин/пароль: `airflow` / `airflow`.

### 4. Создать топик Kafka
    docker compose -f clickhouse/docker-compose-clickhouse.yaml exec kafka /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server kafka:9092 \
      --create --topic smart_meter_stream \
      --partitions 3 --replication-factor 1

### 5. Подключение ClickHouse в Airflow UI
Admin → Connections → Create:
- Connection Id: `click_test`
- Connection Type: `ClickHouse`
- Host: `clickhouse-single-node`, Port: `8123`
- Login: `default`, Password: (пусто), Schema: `default`

### 6. Подключение Kafka в Airflow UI
Admin → Connections → Create:
- Connection Id: `kafka_default`
- Connection Type: `Apache Kafka`
- Extra (JSON):
    {
      "bootstrap.servers": "kafka:9092",
      "group.id": "airflow_kafka_watcher_group",
      "security.protocol": "PLAINTEXT",
      "auto.offset.reset": "earliest"
    }

### 7. Выполнить SQL-инициализацию
    docker compose -f clickhouse/docker-compose-clickhouse.yaml exec -T clickhouse-single-node clickhouse-client < clickhouse/sql/01_init.sql
Проверка:
    docker compose -f clickhouse/docker-compose-clickhouse.yaml exec clickhouse-single-node clickhouse-client --query "SHOW DATABASES;"
Должны быть: `staging`, `storage`, `data_marts`.

### 8. Активировать DAG-и в Airflow UI
Включить переключатели у обоих DAG-ов:
- `smart_meter_kafka_watcher_dag` → On
- `smart_meter_incremental_etl_dag` → On (сам не запускается, расписание None, нужен для TriggerDagRunOperator)

### 9. Запустить генератор
    cd generator
    python3 -m venv venv
    source venv/bin/activate
    pip install -r requirements.txt
    python3 stream_generator.py
    deactivate
Генератор отправит 200 000 сообщений (~4% битый JSON, ~12% аномалии, ~84% валидные). Время: 2–5 мин.

### 10. Дождаться обработки пайплайном (1–3 мин)
Watcher DAG обнаружит сообщения → сенсор из deferred в success → consume микро-батча (50 сообщений) → trigger рабочего DAG → загрузка в clean и errors → проверка баланса через XCom.

### 11. Проверить результат
    docker compose -f clickhouse/docker-compose-clickhouse.yaml exec -T clickhouse-single-node clickhouse-client < clickhouse/sql/02_verify.sql
Ожидаемо:
- Баланс: raw = 200000, clean ≈ 172368, errors ≈ 27632, clean + errors = raw
- Ошибки: invalid_tariff_band (~57%), kafka_json_parse_error (~29%), invalid_voltage (~14%)
- Витрина data_marts.smart_meter_hourly_mart содержит агрегаты по (hour, disco, tariff_band)

## Полная очистка ClickHouse
    docker compose -f clickhouse/docker-compose-clickhouse.yaml exec -T clickhouse-single-node clickhouse-client < clickhouse/sql/00_reset.sql
Удаляет все три базы в правильном порядке (представления → таблицы → базы).

## Остановка
    docker compose -f clickhouse/docker-compose-clickhouse.yaml down
    docker compose -f clickhouse/docker-compose-clickhouse.yaml down -v   # с удалением томов

## Типовые проблемы
- Airflow UI не открывается: подождать 2–3 мин, проверить docker compose logs airflow-webserver
- DAG не запускается: проверить, что переключатель On и созданы подключения click_test, kafka_default
- Баланс не сходится: убедиться, что генератор выдал Sent messages: 200000 и watcher DAG завершил trigger_incremental_etl_dag
- Ошибка Kafka-аутентификации: в kafka_default Extra должно быть bootstrap.servers: kafka:9092 (не localhost)

## Автор
Кузина Дарья, 4 курс, направление Программная инженерия. Лабораторная работа N8 по дисциплине Большие данные.
