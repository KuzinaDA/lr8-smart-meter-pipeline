import csv
import json
from confluent_kafka import Producer

CSV_PATH = "/home/user/clickhouse-airflow-kafka-final/nigerian_energy_and_utilities_household_smart_meter.csv"
TOPIC = "smart_meter_stream"

conf = {
    "bootstrap.servers": "192.168.56.104:9092",
    "client.id": "smart_meter_generator",
}

producer = Producer(conf)


def delivery_report(err, msg):
    if err is not None:
        print("Delivery failed:", err)


def make_business_error(record):
    dirty = dict(record)
    dirty["tariff_band"] = "Z"
    return dirty


BROKEN_JSON = '{"broken_json_payload": 12345'

with open(CSV_PATH, newline="", encoding="utf-8") as f:
    reader = csv.DictReader(f)
    index = 0
    for row in reader:
        index += 1
        if index % 25 == 0:
            payload = BROKEN_JSON
        elif index % 10 == 0:
            payload = json.dumps(make_business_error(row))
        else:
            payload = json.dumps(row)
        producer.produce(
            TOPIC,
            value=payload.encode("utf-8"),
            partition=index % 3,
            callback=delivery_report,
        )
        if index % 1000 == 0:
            producer.poll(0)
            producer.flush()

producer.flush()
print("Sent messages:", index)
