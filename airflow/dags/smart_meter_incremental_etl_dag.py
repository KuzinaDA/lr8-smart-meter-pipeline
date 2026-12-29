import logging
from datetime import datetime, timedelta
from airflow import DAG
from airflow.decorators import task_group
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.operators.python import PythonOperator

CH_CONN_ID = "click_test"
EPOCH = "toDateTime64('1970-01-01 00:00:00', 3, 'Europe/Moscow')"


def alert_on_failure(context):
    ti = context["task_instance"]
    logging.error(f"[ALERT] Task {ti.task_id} failed in DAG {ti.dag_id} after retries exhausted")


def extract_count(x):
    while isinstance(x, (list, tuple)):
        if len(x) == 0:
            return 0
        x = x[-1]
    try:
        return int(x)
    except (TypeError, ValueError):
        return 0


default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(seconds=30),
    "sla": timedelta(minutes=10),
    "on_failure_callback": alert_on_failure,
}

with DAG(
    dag_id="smart_meter_incremental_etl_dag",
    start_date=datetime(2026, 10, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["lr8", "etl"],
) as dag:

    wait_raw_flush = SqlSensor(
        task_id="wait_raw_flush",
        conn_id=CH_CONN_ID,
        sql="SELECT count() FROM staging.smart_meter_raw",
        mode="reschedule",
        poke_interval=10,
        timeout=300,
    )

    @task_group(group_id="load_group")
    def load_group():
        get_max_raw_inserted_at = SQLExecuteQueryOperator(
            task_id="get_max_raw_inserted_at",
            conn_id=CH_CONN_ID,
            do_xcom_push=True,
            sql=f"""
                SELECT
                    (SELECT toString(ifNull(max(raw_record_inserted_at), {EPOCH})) FROM storage.smart_meter_clean) AS lower,
                    (SELECT toString(ifNull(max(record_inserted_at), {EPOCH})) FROM staging.smart_meter_raw) AS upper,
                    (SELECT count() FROM staging.smart_meter_raw
                     WHERE record_inserted_at > (SELECT ifNull(max(raw_record_inserted_at), {EPOCH}) FROM storage.smart_meter_clean)
                       AND record_inserted_at <= (SELECT ifNull(max(record_inserted_at), {EPOCH}) FROM staging.smart_meter_raw)) AS total_new
            """,
        )

        load_valid_data = SQLExecuteQueryOperator(
            task_id="load_valid_data",
            conn_id=CH_CONN_ID,
            do_xcom_push=True,
            sql=[
                """
                INSERT INTO storage.smart_meter_clean
                    (meter_id, disco, feeder_id, timestamp, consumption_kwh, voltage_v,
                     current_a, power_factor, tariff_band, prepaid, price_ngn_kwh, raw_record_inserted_at)
                SELECT
                    meter_id, disco, feeder_id, timestamp, consumption_kwh, voltage_v,
                    current_a, power_factor, tariff_band, prepaid, price_ngn_kwh, raw_record_inserted_at
                FROM staging.smart_meter_valid_view
                WHERE raw_record_inserted_at > '{{ ti.xcom_pull(task_ids="load_group.get_max_raw_inserted_at")[0][0] }}'
                  AND raw_record_inserted_at <= '{{ ti.xcom_pull(task_ids="load_group.get_max_raw_inserted_at")[0][1] }}'
                """,
                """
                SELECT count() FROM storage.smart_meter_clean
                WHERE raw_record_inserted_at > '{{ ti.xcom_pull(task_ids="load_group.get_max_raw_inserted_at")[0][0] }}'
                  AND raw_record_inserted_at <= '{{ ti.xcom_pull(task_ids="load_group.get_max_raw_inserted_at")[0][1] }}'
                """,
            ],
        )

        load_error_data = SQLExecuteQueryOperator(
            task_id="load_error_data",
            conn_id=CH_CONN_ID,
            do_xcom_push=True,
            sql=[
                """
                INSERT INTO staging.smart_meter_errors
                    (meter_id, disco, feeder_id, timestamp, consumption_kwh, voltage_v,
                     current_a, power_factor, tariff_band, prepaid, price_ngn_kwh,
                     raw_record_inserted_at, _topic, _partition, _offset, _error, _raw_message, error_reason)
                SELECT
                    meter_id, disco, feeder_id, timestamp, consumption_kwh, voltage_v,
                    current_a, power_factor, tariff_band, prepaid, price_ngn_kwh,
                    raw_record_inserted_at, _topic, _partition, _offset, _error, _raw_message, error_reason
                FROM staging.smart_meter_errors_view
                WHERE raw_record_inserted_at > '{{ ti.xcom_pull(task_ids="load_group.get_max_raw_inserted_at")[0][0] }}'
                  AND raw_record_inserted_at <= '{{ ti.xcom_pull(task_ids="load_group.get_max_raw_inserted_at")[0][1] }}'
                """,
                """
                SELECT count() FROM staging.smart_meter_errors
                WHERE raw_record_inserted_at > '{{ ti.xcom_pull(task_ids="load_group.get_max_raw_inserted_at")[0][0] }}'
                  AND raw_record_inserted_at <= '{{ ti.xcom_pull(task_ids="load_group.get_max_raw_inserted_at")[0][1] }}'
                """,
            ],
        )

        get_max_raw_inserted_at >> [load_valid_data, load_error_data]

    group = load_group()

    def check_results(**context):
        ti = context["ti"]
        valid = ti.xcom_pull(task_ids="load_group.load_valid_data")
        errors = ti.xcom_pull(task_ids="load_group.load_error_data")
        bounds = ti.xcom_pull(task_ids="load_group.get_max_raw_inserted_at")
        inserted_rows = extract_count(valid)
        inserted_errors = extract_count(errors)
        total_new = 0
        if bounds and bounds[0] and len(bounds[0]) > 2:
            total_new = int(bounds[0][2])
        result = {"inserted_rows": inserted_rows, "inserted_errors": inserted_errors}
        logging.info(f"Balance: {inserted_rows} + {inserted_errors} = {inserted_rows + inserted_errors}, total_new = {total_new}")
        if inserted_rows + inserted_errors != total_new:
            raise ValueError(f"Balance broken: {inserted_rows} + {inserted_errors} != {total_new}")
        ti.xcom_push(key="return_value", value=result)
        return result

    def notify(**context):
        ti = context["ti"]
        summary = ti.xcom_pull(task_ids="check_results", key="return_value")
        logging.info(f"BATCH SUMMARY: {summary}")

    check_results_task = PythonOperator(
        task_id="check_results",
        python_callable=check_results,
        do_xcom_push=True,
    )

    notify_task = PythonOperator(
        task_id="notify",
        python_callable=notify,
    )

    wait_raw_flush >> group >> check_results_task >> notify_task
