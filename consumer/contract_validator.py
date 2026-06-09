"""
Validates a live Avro schema (from Schema Registry) against a declared data contract.
Mirrors the dbt source .yml contract pattern — expected columns, types, nullability.
"""
import yaml
from dataclasses import dataclass


@dataclass
class Violation:
    kind: str   # "added", "removed", "type_changed", "nullability_changed"
    column: str
    detail: str

    def __str__(self):
        return f"[{self.kind.upper()}] {self.column}: {self.detail}"


def load_contract(path: str) -> dict:
    with open(path) as f:
        return yaml.safe_load(f)


def _avro_fields_to_dict(fields: list) -> dict:
    """Flatten Avro field list → {name: {type, nullable}}."""
    result = {}
    for field in fields:
        raw_type = field["type"]
        if isinstance(raw_type, list):
            # union like ["null", "string"] → nullable string
            non_null = [t for t in raw_type if t != "null"]
            base_type = non_null[0] if non_null else "null"
            nullable = "null" in raw_type
        else:
            base_type = raw_type
            nullable = False
        result[field["name"]] = {"type": base_type, "nullable": nullable}
    return result


def validate(contract: dict, avro_schema: dict) -> list[Violation]:
    violations = []
    contract_cols = contract["columns"]
    live_cols = _avro_fields_to_dict(avro_schema["fields"])

    # Columns in contract but missing from live schema
    for col, spec in contract_cols.items():
        if col not in live_cols:
            violations.append(Violation("removed", col, f"expected in contract but not in live schema"))
            continue

        live = live_cols[col]

        # Type change
        if spec["type"] != live["type"]:
            violations.append(Violation(
                "type_changed", col,
                f"contract={spec['type']} live={live['type']}"
            ))

        # Nullability change
        contract_nullable = bool(spec.get("nullable", False))
        if contract_nullable != live["nullable"]:
            violations.append(Violation(
                "nullability_changed", col,
                f"contract nullable={contract_nullable} live nullable={live['nullable']}"
            ))

    # Columns in live schema but not in contract
    for col in live_cols:
        if col not in contract_cols:
            violations.append(Violation("added", col, f"new column not declared in contract"))

    return violations
