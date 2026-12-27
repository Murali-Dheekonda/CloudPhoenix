import hashlib
import json
import sqlite3

from collections import Counter
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]

RAW_DIR = ROOT / "data" / "raw"

PROCESSED_FILE = (
    ROOT / "data" / "processed" / "transactions.jsonl"
)

QUARANTINE_FILE = (
    ROOT / "data" / "quarantine" / "rejected.jsonl"
)

DB_PATH = ROOT / "data" / "processed" / "delivery.db"

REPORT_FILE = ROOT / "logs" / "audit_report.json"


def read_jsonl(path):
    with path.open("r", encoding="utf-8") as file:
        return [
            json.loads(line)
            for line in file
            if line.strip()
        ]


def run_audit():
    batches = sorted(RAW_DIR.glob("batch_*.jsonl"))

    total_records = 0
    corrupted_batches = []

    for batch in batches:
        payload = batch.read_bytes()

        actual_hash = hashlib.sha256(payload).hexdigest()
        expected_hash = batch.stem.removeprefix("batch_")

        if actual_hash != expected_hash:
            corrupted_batches.append(batch.name)

        total_records += len(payload.splitlines())

    valid_records = read_jsonl(PROCESSED_FILE)
    rejected_records = read_jsonl(QUARANTINE_FILE)

    expected_events = {
        record["event_id"]: record
        for record in valid_records
    }

    with closing(
        sqlite3.connect(
            f"{DB_PATH.as_uri()}?mode=ro",
            uri=True
        )
    ) as connection:

        rows = connection.execute(
            "SELECT event_id, payload FROM events"
        ).fetchall()

    delivered_events = {
        event_id: json.loads(payload)
        for event_id, payload in rows
    }

    pending = set(expected_events) - set(delivered_events)

    unexpected = set(delivered_events) - set(expected_events)

    mismatched = [
        event_id
        for event_id in expected_events.keys()
        & delivered_events.keys()
        if expected_events[event_id] != delivered_events[event_id]
    ]

    checks = {
        "raw_batches_present": bool(batches),
        "checksum_integrity": not corrupted_batches,
        "record_reconciliation": (
            total_records ==
            len(valid_records) + len(rejected_records)
        ),
        "unique_event_ids": (
            len(expected_events) == len(valid_records)
        ),
        "no_unexpected_deliveries": not unexpected,
        "payload_integrity": not mismatched
    }

    if not all(checks.values()):
        status = "INTEGRITY_FAILURE"

    elif pending:
        status = "DEGRADED"

    else:
        status = "HEALTHY"

    report = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "pipeline_status": status,
        "total_records": total_records,
        "valid_records": len(valid_records),
        "rejected_records": len(rejected_records),
        "delivered_records": len(delivered_events),
        "pending_records": len(pending),
        "pending_event_ids": sorted(pending),
        "unexpected_event_ids": sorted(unexpected),
        "mismatched_event_ids": sorted(mismatched),
        "corrupted_batches": corrupted_batches,

        "failure_breakdown": dict(
            Counter(
                record["error"]
                for record in rejected_records
            )
        ),

        "integrity_checks": checks
    }

    REPORT_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    REPORT_FILE.write_text(
        json.dumps(report, indent=4),
        encoding="utf-8"
    )

    print("CloudPhoenix: Pipeline Health Audit")
    print("-" * 40)

    for key, result in checks.items():
        print(f"{key}: {'PASS' if result else 'FAIL'}")

    print(f"\nPipeline status: {status}")
    print(f"Total records: {total_records}")
    print(f"Delivered records: {len(delivered_events)}")
    print(f"Pending records: {len(pending)}")

    print(f"Report: {REPORT_FILE}")


if __name__ == "__main__":
    run_audit()
    