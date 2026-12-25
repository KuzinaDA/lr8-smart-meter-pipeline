from datetime import datetime
from airflow import DAG
from airflow.providers.apache.kafka.sensors.kafka import AwaitMessageSensor
from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

KAFKA_CONN_ID = 'kafka_default'
TOPIC_NAME = 'smart_meter_stream'

with DAG(
    dag_id='smart_meter_kafka_watcher_dag',
    start_date=datetime(2026, 10, 1),
    schedule_interval='@continuous',
    max_active_runs=1,
    catchup=False,
    tags=['lr8', 'kafka', 'deferrable'],
) as dag:

    wait_for_kafka_stream = AwaitMessageSensor(
        task_id='wait_for_kafka_stream',
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC_NAME],
        apply_function='my_callbacks.check_kafka_message',
        poll_timeout=5,
        poll_interval=10,
    )

    consume_microbatch = ConsumeFromTopicOperator(
        task_id='consume_microbatch',
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC_NAME],
        apply_function='my_callbacks.process_consumed_batch',
        commit_cadence='end_of_operator',
        max_messages=50,
        max_batch_size=50,
        poll_timeout=10,
    )

    trigger_etl_dag = TriggerDagRunOperator(
        task_id='trigger_incremental_etl_dag',
        trigger_dag_id='smart_meter_incremental_etl_dag',
        wait_for_completion=True,
        poke_interval=10,
        deferrable=True,
    )

    wait_for_kafka_stream >> consume_microbatch >> trigger_etl_dag
