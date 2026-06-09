"""
Simulates Debezium CDC events for the 'assets' table.
Mirrors the envelope shape of kafka_dsp_massdriver_production_wal:
  { op: c/u/d, before: {...}, after: {...}, source: { table: 'assets', ts_ms: ... } }
"""
import json
import time
import uuid
import random
import argparse
from confluent_kafka import Producer
from producer.schema_registry import register_schema, get_latest_schema

TOPIC = "massdriver_wal"
BOOTSTRAP = "localhost:9092"
SCHEMA_REGISTRY_URL = "http://localhost:8081"


def make_asset(asset_id=None, schema_version=1):
    base = {
        "id": asset_id or str(uuid.uuid4()),
        "account_id": str(uuid.uuid4()),
        "project_id": str(uuid.uuid4()),
        "name": f"clip_{random.randint(1000, 9999)}.mp4",
        "size": random.randint(1_000_000, 500_000_000),
        "status": random.choice(["processing", "complete", "error"]),
        "inserted_at": int(time.time() * 1000),
        "updated_at": int(time.time() * 1000),
        "deleted_at": None,
    }
    if schema_version == 2:
        base["storage_region"] = random.choice(["us-east-1", "eu-west-1", None])
    return base


def make_event(op, after=None, before=None, schema_version=1):
    return {
        "op": op,
        "before": before,
        "after": after,
        "source": {
            "table": "assets",
            "ts_ms": int(time.time() * 1000),
            "schema": "massdriver",
        },
    }


def delivery_report(err, msg):
    if err:
        print(f"  [ERROR] delivery failed: {err}")
    else:
        print(f"  [OK]    offset={msg.offset()}  partition={msg.partition()}")


def run(n_events=10, schema_version=1):
    schema_file = f"schemas/assets_v{schema_version}.avsc"
    with open(schema_file) as f:
        schema_json = f.read()

    subject = "massdriver_wal-value"
    schema_id = register_schema(SCHEMA_REGISTRY_URL, subject, schema_json)
    print(f"\nSchema v{schema_version} registered → schema_id={schema_id}")
    print(f"Publishing {n_events} events to topic '{TOPIC}'...\n")

    producer = Producer({"bootstrap.servers": BOOTSTRAP})

    for i in range(n_events):
        op = random.choices(["c", "u", "d"], weights=[6, 3, 1])[0]
        asset_id = str(uuid.uuid4())
        asset = make_asset(asset_id, schema_version)

        if op == "c":
            event = make_event("c", after=asset, schema_version=schema_version)
        elif op == "u":
            event = make_event("u", before=make_asset(asset_id, schema_version), after=asset, schema_version=schema_version)
        else:
            event = make_event("d", before=make_asset(asset_id, schema_version), schema_version=schema_version)

        value = json.dumps(event).encode()
        key = asset_id.encode()

        print(f"  event {i+1:02d}  op={op}  id={asset_id[:8]}...")
        producer.produce(TOPIC, key=key, value=value, callback=delivery_report)
        producer.poll(0)
        time.sleep(0.1)

    producer.flush()
    print(f"\nDone. {n_events} events sent.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--events", type=int, default=10)
    parser.add_argument("--schema-version", type=int, default=1, choices=[1, 2])
    args = parser.parse_args()
    run(args.events, args.schema_version)
