"""
Diffs two Avro schemas (previous vs current registry version).
Classifies changes as breaking or additive — same logic as
Runs the same logic as a daily schema-diff DAG but on schema objects
rather than information_schema snapshots — making it event-driven.
"""
from dataclasses import dataclass


@dataclass
class SchemaChange:
    kind: str       # "added", "removed", "type_changed"
    breaking: bool
    column: str
    detail: str

    def __str__(self):
        tag = "BREAKING" if self.breaking else "additive"
        return f"[{self.kind.upper()} / {tag}] {self.column}: {self.detail}"


def _fields_to_dict(fields: list) -> dict:
    result = {}
    for f in fields:
        raw = f["type"]
        if isinstance(raw, list):
            non_null = [t for t in raw if t != "null"]
            base = non_null[0] if non_null else "null"
        else:
            base = raw
        result[f["name"]] = base
    return result


def diff(previous: dict, current: dict) -> list[SchemaChange]:
    """Compare two Avro schema dicts. Returns list of SchemaChange."""
    if previous is None:
        return []

    prev_fields = _fields_to_dict(previous.get("fields", []))
    curr_fields = _fields_to_dict(current.get("fields", []))

    changes = []

    # Removed columns — always breaking
    for col in prev_fields:
        if col not in curr_fields:
            changes.append(SchemaChange("removed", True, col, f"was {prev_fields[col]}"))

    # Added columns — additive (not breaking)
    for col in curr_fields:
        if col not in prev_fields:
            changes.append(SchemaChange("added", False, col, f"type={curr_fields[col]}"))

    # Type changes — breaking
    for col in prev_fields:
        if col in curr_fields and prev_fields[col] != curr_fields[col]:
            changes.append(SchemaChange(
                "type_changed", True, col,
                f"{prev_fields[col]} → {curr_fields[col]}"
            ))

    return changes
