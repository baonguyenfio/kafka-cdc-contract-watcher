# kafka-cdc-contract-watcher

Real-time schema contract enforcement for Kafka CDC pipelines.

Detects schema drift the moment a new schema version is registered — not on a daily cron.
When drift is found it classifies breaking vs additive changes, validates against a declared
data contract, and auto-generates the updated dbt staging model.

---

## The problem it solves

A common pattern in CDC pipelines is to run a daily job that diffs `information_schema.columns`
snapshots to catch upstream schema changes. That works, but it means a breaking schema change
(column dropped, type narrowed) can silently corrupt downstream models for up to 24 hours before
anyone notices.

This project replaces that batch check with a streaming one: the consumer detects a new schema
version on the first message that carries it, fires an alert immediately, and outputs the
regenerated dbt staging SQL so the fix is ready before the incident is even acknowledged.

---

## Architecture

```
Producer                    Kafka               Consumer
─────────────────────       ─────────────────   ───────────────────────────────────────
Debezium-envelope events --> massdriver_wal  --> offset-tracked consumer
Avro schema registered  --> Schema Registry --> schema version poll on each message
                                                    │
                                                    ├── schema diff (v_prev → v_current)
                                                    │     breaking vs additive classification
                                                    │
                                                    ├── contract validation
                                                    │     contracts/assets.yml vs live schema
                                                    │
                                                    ├── alert (stdout + optional Slack webhook)
                                                    │
                                                    └── dbt staging SQL codegen
                                                          reg_to_staging.py → SELECT skeleton
```

---

## Stack

| Component | Purpose |
|---|---|
| Kafka + Zookeeper | Message broker |
| Confluent Schema Registry | Avro schema versioning |
| Kafdrop | Browser UI for topics and messages |
| `confluent-kafka` (Python) | Producer and consumer |
| `fastavro` | Avro schema parsing |
| PyYAML | Data contract loading |

All infrastructure runs locally via Docker Compose. No cloud credentials required.

---

## Quick start

**Prerequisites:** Docker Desktop, Python 3.12+

```bash
# 1. Start the stack
docker compose up -d

# 2. Install Python dependencies
pip install -r requirements.txt

# 3. Verify Schema Registry is up
curl http://localhost:8081/subjects   # should return []

# 4. Open Kafdrop UI
open http://localhost:9000
```

---

## Demo walkthrough

### Act 1 — Steady state

Publish events using the baseline schema. Consumer validates against the contract and
finds no violations.

```bash
python3 -m producer.producer --events 10 --schema-version 1
```

In a second terminal:

```bash
python3 -m consumer.consumer
```

Expected output:
```
*** Schema version changed: None → 1 ***
Contract check: OK (schema v1 matches contract)

offset=0  op=c  table=assets  id=...
offset=1  op=u  table=assets  id=...
```

---

### Act 2 — Schema drift

While the consumer is running, publish events using the v2 schema.
`assets_v2.avsc` adds a `storage_region` column and promotes `size` from `int` to `long`.

```bash
# In the original terminal
python3 -m producer.producer --events 5 --schema-version 2
```

The consumer detects the new schema version on the first v2 message and fires immediately:

```
*** Schema version changed: 1 → 2 ***

Schema diff (2 change(s)):
  [ADDED / additive]      storage_region: type=string
  [TYPE_CHANGED / BREAKING] size: int → long

Contract violations (2):
  [TYPE_CHANGED] size: contract=int live=long
  [ADDED] storage_region: new column not declared in contract

============================================================
  SCHEMA DRIFT ALERT
  Subject : massdriver_wal-value
  Version : 2
  Changes : 2 (1 breaking)
  ...
  Auto-generated dbt staging skeleton:
  ------------------------------------------------------------
  -- Auto-generated from Schema Registry: massdriver_wal-value v2

  raw_assets_events AS (
      SELECT key, value AS json_data, `offset`
      FROM {{ source('kafka', 'massdriver_wal') }}
      WHERE value:source:table = 'assets'
        AND value:op not in ('d', 'r')
      {%- if is_incremental() %}
      AND `offset` > (SELECT max_offset FROM last_offset)
      {%- endif %}
  )
  SELECT
      after.id::TEXT,
      after.account_id::TEXT,
      ...
      after.size::BIGINT,          -- promoted from INT
      after.storage_region::TEXT   -- new column
  FROM raw_assets_events
  WHERE op <> 'd'
  ------------------------------------------------------------
============================================================
```

---

### Act 3 — Generate staging SQL manually

Run codegen against any schema version on demand:

```bash
# Latest version
python3 -m codegen.reg_to_staging --subject massdriver_wal-value

# Specific version
python3 -m codegen.reg_to_staging --subject massdriver_wal-value --version 1
```

---

## Slack alerts

Set `SLACK_WEBHOOK_URL` to route drift alerts to a channel:

```bash
export SLACK_WEBHOOK_URL=https://hooks.slack.com/services/...
python3 -m consumer.consumer
```

The alert includes change classification, contract violations, and a link to the schema version.

---

## Project layout

```
kafka-cdc-contract-watcher/
├── docker-compose.yml
├── requirements.txt
│
├── contracts/
│   └── assets.yml              # data contract: expected columns, types, nullability
│
├── schemas/
│   ├── assets_v1.avsc          # baseline Avro schema
│   └── assets_v2.avsc          # drift schema (added column + type promotion)
│
├── producer/
│   ├── producer.py             # publishes Debezium-envelope events (c/u/d ops)
│   └── schema_registry.py      # register / fetch schemas from Confluent Schema Registry
│
├── consumer/
│   ├── consumer.py             # offset-tracked consumer loop
│   ├── schema_diff.py          # diffs two Avro schemas, classifies breaking vs additive
│   ├── contract_validator.py   # validates live schema against contracts/*.yml
│   └── alert.py                # stdout + optional Slack webhook
│
└── codegen/
    └── reg_to_staging.py       # schema registry → typed dbt SELECT skeleton
```

---

## How it maps to production

| This project | Production equivalent |
|---|---|
| `producer.py` Debezium envelope | Actual Debezium WAL topic events |
| `schema_registry.py` | `confluent_kafka.schema_registry.SchemaRegistryClient` |
| `consumer.py` offset watermark | `AND offset > (SELECT max_offset FROM last_offset)` |
| `contracts/assets.yml` | dbt source `.yml` column-level data tests |
| `schema_diff.py` | `check_for_massdriver_schema_changes.py` (daily DAG) |
| `alert.py` | `util/slack.py` failure callbacks with owner routing |
| `reg_to_staging.py` | `reg_to_script.py` / `generate_kafka_scripts.py` |

The key difference: production runs schema drift detection on a daily schedule.
This consumer detects drift on the first message that carries a new schema version.

---

## Teardown

```bash
docker compose down
```
