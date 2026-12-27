import argparse
import json
import sqlite3
import time
from contextlib import closing
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]

INPUT_FILE = (
    PROJECT_ROOT / "data" / "processed" / "transactions.jsonl"
)

DB_PATH = (
    PROJECT_ROOT / "data" / "processed" / "delivery.db"
)

FAILURE_FILE = (
    PROJECT_ROOT / "data" / "quarantine" / "delivery_failures.jsonl"
)


class TransientDeliveryError(Exception):
    pass


def deliver_event(connection, record, demo_failures=False):
    event_id = record["event_id"]

    payload = json.dumps(record, sort_keys=True)

    existing = connection.execute(
        "SELECT payload FROM events WHERE event_id = ?",
        (event_id,)
    ).fetchone()

    if existing:
        if existing[0] != payload:
            raise ValueError(f"Conflicting event: {event_id}")

        print(f"{event_id}: Already delivered. Skipped.")
        return "skipped"

    max_attempts = 3

    for attempt in range(1, max_attempts + 1):

        try:
            if demo_failures:
                if event_id == "EV002" and attempt < 3:
                    raise TransientDeliveryError(
                        "Simulated service timeout"
                    )

                if event_id == "EV003":
                    raise TransientDeliveryError(
                        "Simulated service unavailable"
                    )

            with connection:
                connection.execute(
                    """
                    INSERT INTO events (event_id, payload)
                    VALUES (?, ?)
                    """,
                    (event_id, payload)
                )

            print(
                f"{event_id}: Delivered on attempt {attempt}"
            )

            return "delivered"

        except TransientDeliveryError as error:
            print(
                f"{event_id}: Attempt {attempt} failed: {error}"
            )

            if attempt == max_attempts:
                return "failed"

            delay = 0.5 * (2 ** (attempt - 1))

            print(f"Retrying in {delay} seconds...")
            time.sleep(delay)


def run_recovery(demo_failures=False):
    counts = {
        "delivered": 0,
        "skipped": 0,
        "failed": 0
    }

    FAILURE_FILE.parent.mkdir(parents=True, exist_ok=True)

    with closing(sqlite3.connect(DB_PATH)) as connection:

        with connection:
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS events (
                    event_id TEXT PRIMARY KEY,
                    payload TEXT NOT NULL
                )
                """
            )

        with (
            INPUT_FILE.open("r", encoding="utf-8") as source,
            FAILURE_FILE.open("w", encoding="utf-8") as failures
        ):
            for line in source:
                record = json.loads(line)

                result = deliver_event(
                    connection, record, demo_failures
                )

                counts[result] += 1

                if result == "failed":
                    failures.write(
                        json.dumps({
                            "event": record,
                            "reason": "RETRIES_EXHAUSTED"
                        }) + "\n"
                    )

    print("\nCloudPhoenix: Recovery summary")

    for status, count in counts.items():
        print(f"{status.capitalize()}: {count}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--demo-failures",
        action="store_true"
    )

    args = parser.parse_args()

    run_recovery(args.demo_failures)
    