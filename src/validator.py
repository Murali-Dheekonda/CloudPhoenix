import json
import math
from collections import Counter
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]

RAW_DIR = PROJECT_ROOT / "data" / "raw"
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"
QUARANTINE_DIR = PROJECT_ROOT / "data" / "quarantine"


def validate_record(raw_line, seen_events):
    try:
        record = json.loads(raw_line)
    except json.JSONDecodeError:
        return None, "MALFORMED_JSON"

    if not isinstance(record, dict):
        return None, "INVALID_SCHEMA"

    required_fields = {
        "event_id", "order_id", "amount", "currency"
    }

    if not required_fields.issubset(record):
        return None, "MISSING_FIELDS"

    event_id = record["event_id"]
    order_id = record["order_id"]
    amount = record["amount"]

    if not isinstance(event_id, str) or not event_id.strip():
        return None, "INVALID_EVENT_ID"

    if not isinstance(order_id, str) or not order_id.strip():
        return None, "INVALID_ORDER_ID"

    if type(amount) not in (int, float):
        return None, "INVALID_AMOUNT"

    if isinstance(amount, float) and not math.isfinite(amount):
        return None, "INVALID_AMOUNT"

    if amount <= 0:
        return None, "INVALID_AMOUNT"

    if record["currency"] != "GBP":
        return None, "INVALID_CURRENCY"

    if event_id in seen_events:
        return None, "DUPLICATE_EVENT"

    seen_events.add(event_id)

    return record, None


def run_validation():
    PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
    QUARANTINE_DIR.mkdir(parents=True, exist_ok=True)

    batches = sorted(RAW_DIR.glob("batch_*.jsonl"))

    if not batches:
        print("No raw batches found.")
        return

    seen_events = set()
    failures = Counter()
    accepted = 0
    rejected = 0

    processed_file = PROCESSED_DIR / "transactions.jsonl"
    rejected_file = QUARANTINE_DIR / "rejected.jsonl"

    with (
        processed_file.open("w", encoding="utf-8") as valid_output,
        rejected_file.open("w", encoding="utf-8") as invalid_output
    ):
        for batch in batches:
            with batch.open("r", encoding="utf-8") as source:
                for line_number, raw_line in enumerate(source, 1):
                    record, error = validate_record(
                        raw_line, seen_events
                    )

                    if error:
                        rejected += 1
                        failures[error] += 1

                        failed_record = {
                            "batch": batch.name,
                            "line_number": line_number,
                            "error": error,
                            "raw_data": raw_line.rstrip("\r\n")
                        }

                        invalid_output.write(
                            json.dumps(failed_record) + "\n"
                        )
                    else:
                        accepted += 1
                        valid_output.write(
                            json.dumps(record) + "\n"
                        )

    print("CloudPhoenix: Validation completed")
    print(f"Total records: {accepted + rejected}")
    print(f"Accepted records: {accepted}")
    print(f"Rejected records: {rejected}")

    print("\nFailure breakdown:")

    for error, count in failures.items():
        print(f"{error}: {count}")


if __name__ == "__main__":
    run_validation()
    