"""
Alert on schema drift. Prints a structured report to stdout.
Slot in a Slack webhook URL via SLACK_WEBHOOK_URL env var to get real Slack alerts
— set SLACK_WEBHOOK_URL env var to route alerts to a Slack channel.
"""
import os
import json
import requests
from datetime import datetime


def fire_alert(subject: str, version: int, changes: list, violations: list, staging_sql: str = None):
    timestamp = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S UTC")
    breaking = [c for c in changes if c.breaking]

    lines = [
        "",
        "=" * 60,
        f"  SCHEMA DRIFT ALERT",
        f"  Subject : {subject}",
        f"  Version : {version}",
        f"  Time    : {timestamp}",
        f"  Changes : {len(changes)} ({len(breaking)} breaking)",
        "-" * 60,
    ]
    for c in changes:
        lines.append(f"  {c}")
    lines.append("-" * 60)
    lines.append(f"  Contract violations: {len(violations)}")
    for v in violations:
        lines.append(f"  {v}")
    if staging_sql:
        lines += [
            "",
            "  Auto-generated dbt staging skeleton:",
            "-" * 60,
        ]
        for sql_line in staging_sql.splitlines():
            lines.append(f"  {sql_line}")
        lines.append("-" * 60)

    lines.append("=" * 60)
    lines.append("")

    print("\n".join(lines))

    webhook_url = os.getenv("SLACK_WEBHOOK_URL")
    if webhook_url:
        _send_slack(webhook_url, subject, version, changes, violations, timestamp)


def _send_slack(webhook_url, subject, version, changes, violations, timestamp):
    breaking = [c for c in changes if c.breaking]
    color = "danger" if breaking else "warning"
    change_text = "\n".join(f"• {c}" for c in changes) or "none"
    violation_text = "\n".join(f"• {v}" for v in violations) or "none"

    payload = {
        "attachments": [{
            "color": color,
            "title": f":warning: Schema drift detected — {subject} v{version}",
            "fields": [
                {"title": "Changes", "value": change_text, "short": False},
                {"title": "Contract violations", "value": violation_text, "short": False},
            ],
            "footer": f"kafka-cdc-contract-watcher | {timestamp}",
        }]
    }
    try:
        resp = requests.post(webhook_url, data=json.dumps(payload),
                             headers={"Content-Type": "application/json"})
        resp.raise_for_status()
        print("  Slack alert sent.")
    except Exception as e:
        print(f"  Slack alert failed: {e}")
