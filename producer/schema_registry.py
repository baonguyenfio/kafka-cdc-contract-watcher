"""Schema Registry client — mirrors reg_to_script.py's SchemaRegistryClient usage."""
import json
import requests


def register_schema(registry_url: str, subject: str, schema_json: str) -> int:
    payload = {"schema": schema_json, "schemaType": "AVRO"}
    resp = requests.post(
        f"{registry_url}/subjects/{subject}/versions",
        headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
        data=json.dumps(payload),
    )
    resp.raise_for_status()
    return resp.json()["id"]


def get_latest_schema(registry_url: str, subject: str) -> dict:
    resp = requests.get(f"{registry_url}/subjects/{subject}/versions/latest")
    resp.raise_for_status()
    data = resp.json()
    return {
        "version": data["version"],
        "schema_id": data["id"],
        "schema": json.loads(data["schema"]),
    }


def get_all_versions(registry_url: str, subject: str) -> list[int]:
    resp = requests.get(f"{registry_url}/subjects/{subject}/versions")
    if resp.status_code == 404:
        return []
    resp.raise_for_status()
    return resp.json()


def get_schema_by_version(registry_url: str, subject: str, version: int) -> dict:
    resp = requests.get(f"{registry_url}/subjects/{subject}/versions/{version}")
    resp.raise_for_status()
    data = resp.json()
    return {
        "version": data["version"],
        "schema_id": data["id"],
        "schema": json.loads(data["schema"]),
    }
