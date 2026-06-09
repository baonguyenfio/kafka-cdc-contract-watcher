"""
Schema Registry → dbt staging SELECT skeleton.
Direct port of reg_to_script.py / dbt_extract_statement_from_topic() from production.
Given a subject, fetches the latest schema and emits a typed dbt SELECT statement.

Usage:
  python3 -m codegen.reg_to_staging --subject massdriver_wal-value
  python3 -m codegen.reg_to_staging --subject massdriver_wal-value --version 1
"""
import argparse
from producer.schema_registry import get_latest_schema, get_schema_by_version

SCHEMA_REGISTRY_URL = "http://localhost:8081"

# Mirrors convert_to_sql_dtype() in reg_to_script.py
AVRO_TO_SQL = {
    "string":  "TEXT",
    "int":     "INT",
    "long":    "BIGINT",
    "double":  "DOUBLE",
    "float":   "FLOAT",
    "boolean": "BOOL",
    "bytes":   "TEXT",
    "null":    "TEXT",
}


def avro_type_to_sql(avro_type) -> str:
    if isinstance(avro_type, list):
        non_null = [t for t in avro_type if t != "null"]
        base = non_null[0] if non_null else "null"
    else:
        base = avro_type
    return AVRO_TO_SQL.get(base, "TEXT")


def generate(subject: str, version: int | None = None) -> str:
    if version:
        meta = get_schema_by_version(SCHEMA_REGISTRY_URL, subject, version)
    else:
        meta = get_latest_schema(SCHEMA_REGISTRY_URL, subject)

    schema = meta["schema"]
    schema_version = meta["version"]
    table_name = schema.get("name", subject)

    lines = [
        f"-- Auto-generated from Schema Registry: {subject} v{schema_version}",
        f"-- Source: dbt_extract_statement_from_topic('{subject}')",
        f"",
        f"raw_{table_name}_events AS (",
        f"    SELECT key, value AS json_data, `offset`",
        f"    FROM {{{{ source('kafka', 'massdriver_wal') }}}}",
        f"    WHERE value:source:table = '{table_name}'",
        f"      AND value:op not in ('d', 'r')",
        f"    {{%- if is_incremental() %}}",
        f"    AND `offset` > (SELECT max_offset FROM last_offset)",
        f"    {{%- endif %}}",
        f")",
        f"SELECT",
    ]

    fields = schema.get("fields", [])
    for i, field in enumerate(fields):
        sql_type = avro_type_to_sql(field["type"])
        comma = "," if i < len(fields) - 1 else ""
        lines.append(f"    after.{field['name']}::{sql_type}{comma}")

    lines += [
        f"FROM raw_{table_name}_events",
        f"WHERE op <> 'd'",
    ]

    return "\n".join(lines)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--subject", required=True)
    parser.add_argument("--version", type=int, default=None)
    args = parser.parse_args()

    sql = generate(args.subject, args.version)
    print(sql)
