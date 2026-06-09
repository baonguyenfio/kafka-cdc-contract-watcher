"""
Offset-tracked consumer for massdriver_wal.
On each message:
  1. Checks if schema version changed (Schema Registry poll)
  2. If changed: diffs old vs new schema, validates new schema vs contract
  3. Prints violations and fires alert
Mirrors the offset watermark pattern:
  AND `offset` > (SELECT max_offset FROM last_offset)
"""
import json
import time
from confluent_kafka import Consumer, KafkaError

from producer.schema_registry import get_latest_schema, get_schema_by_version
from consumer.schema_diff import diff
from consumer.contract_validator import load_contract, validate
from consumer.alert import fire_alert
from codegen.reg_to_staging import generate as generate_staging_sql

TOPIC = "massdriver_wal"
BOOTSTRAP = "localhost:9092"
SCHEMA_REGISTRY_URL = "http://localhost:8081"
CONTRACT_PATH = "contracts/assets.yml"
SUBJECT = "massdriver_wal-value"


def run():
    contract = load_contract(CONTRACT_PATH)
    print(f"Contract loaded: {CONTRACT_PATH} ({len(contract['columns'])} columns)\n")

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "contract-watcher",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC])

    last_schema_version = None
    last_schema = None
    max_offset = -1

    print(f"Consuming from '{TOPIC}' (Ctrl+C to stop)...\n")
    print("-" * 60)

    try:
        while True:
            msg = consumer.poll(timeout=2.0)

            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    print(f"  [EOF] reached end of partition {msg.partition()}")
                else:
                    print(f"  [ERROR] {msg.error()}")
                continue

            offset = msg.offset()
            # Skip already-processed offsets (mirrors the MAX(offset) watermark pattern)
            if offset <= max_offset:
                continue
            max_offset = offset

            event = json.loads(msg.value().decode())
            op = event.get("op", "?")
            table = event.get("source", {}).get("table", "?")
            record_id = msg.key().decode() if msg.key() else "?"

            print(f"  offset={offset}  op={op}  table={table}  id={str(record_id)[:8]}...")

            # Check if schema version changed since last message
            latest = get_latest_schema(SCHEMA_REGISTRY_URL, SUBJECT)
            current_version = latest["version"]

            if current_version != last_schema_version:
                print(f"\n  *** Schema version changed: {last_schema_version} → {current_version} ***")

                current_schema = latest["schema"]

                # On first message, diff against the previous registry version (if one exists)
                # so a cold-start still shows what changed relative to what was deployed before
                compare_against = last_schema
                if compare_against is None and current_version > 1:
                    prev = get_schema_by_version(SCHEMA_REGISTRY_URL, SUBJECT, current_version - 1)
                    compare_against = prev["schema"]

                # Diff old vs new schema
                changes = diff(compare_against, current_schema)
                if changes:
                    print(f"\n  Schema diff ({len(changes)} change(s)):")
                    for c in changes:
                        print(f"    {c}")

                # Validate new schema vs contract
                violations = validate(contract, current_schema)
                if violations:
                    print(f"\n  Contract violations ({len(violations)}):")
                    for v in violations:
                        print(f"    {v}")

                    # Auto-generate updated dbt staging model
                    staging_sql = generate_staging_sql(SUBJECT, version=current_version)
                    fire_alert(
                        subject=SUBJECT,
                        version=current_version,
                        changes=changes,
                        violations=violations,
                        staging_sql=staging_sql,
                    )
                else:
                    print(f"  Contract check: OK (schema v{current_version} matches contract)")

                print()
                last_schema_version = current_version
                last_schema = current_schema

            consumer.commit(msg)

    except KeyboardInterrupt:
        print(f"\nStopped. Last offset processed: {max_offset}")
    finally:
        consumer.close()


if __name__ == "__main__":
    run()
