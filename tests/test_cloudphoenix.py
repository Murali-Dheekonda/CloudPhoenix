import io
import json
import sqlite3
import tempfile
import unittest

from contextlib import ExitStack, redirect_stdout
from pathlib import Path
from unittest.mock import patch, call

from src import ingestion, validator, recovery, audit


def sample_event(event_id="EV001", amount=149.99):
    return {
        "event_id": event_id,
        "order_id": "ORD001",
        "amount": amount,
        "currency": "GBP"
    }


class TestValidator(unittest.TestCase):

    def test_valid_transaction(self):
        record = sample_event()

        result, error = validator.validate_record(
            json.dumps(record), set()
        )

        self.assertEqual(result, record)
        self.assertIsNone(error)

    def test_duplicate_transaction(self):
        record = sample_event()

        _, error = validator.validate_record(
            json.dumps(record), {"EV001"}
        )

        self.assertEqual(error, "DUPLICATE_EVENT")

    def test_invalid_amount(self):
        record = sample_event(amount=-50)

        _, error = validator.validate_record(
            json.dumps(record), set()
        )

        self.assertEqual(error, "INVALID_AMOUNT")

    def test_corrupted_json(self):
        _, error = validator.validate_record(
            '{"event_id":', set()
        )

        self.assertEqual(error, "MALFORMED_JSON")

    def test_missing_fields(self):
        _, error = validator.validate_record(
            '{"event_id":"EV001"}', set()
        )

        self.assertEqual(error, "MISSING_FIELDS")

    def test_invalid_currency(self):
        record = sample_event()
        record["currency"] = "INVALID"

        _, error = validator.validate_record(
            json.dumps(record), set()
        )

        self.assertEqual(error, "INVALID_CURRENCY")


class TestRecovery(unittest.TestCase):

    def setUp(self):
        self.connection = sqlite3.connect(":memory:")

        self.connection.execute(
            """
            CREATE TABLE events (
                event_id TEXT PRIMARY KEY,
                payload TEXT NOT NULL
            )
            """
        )

        self.addCleanup(self.connection.close)

    def test_successful_delivery(self):
        with redirect_stdout(io.StringIO()):
            result = recovery.deliver_event(
                self.connection, sample_event()
            )

        self.assertEqual(result, "delivered")

    def test_automatic_retry(self):
        with (
            patch("src.recovery.time.sleep") as sleep,
            redirect_stdout(io.StringIO())
        ):
            result = recovery.deliver_event(
                self.connection,
                sample_event("EV002"),
                demo_failures=True
            )

        self.assertEqual(result, "delivered")

        self.assertEqual(
            sleep.call_args_list,
            [call(0.5), call(1.0)]
        )

    def test_retry_exhaustion_and_replay(self):
        record = sample_event("EV003")

        with (
            patch("src.recovery.time.sleep"),
            redirect_stdout(io.StringIO())
        ):
            failed = recovery.deliver_event(
                self.connection,
                record,
                demo_failures=True
            )

            recovered = recovery.deliver_event(
                self.connection, record
            )

            duplicate = recovery.deliver_event(
                self.connection, record
            )

        self.assertEqual(failed, "failed")
        self.assertEqual(recovered, "delivered")
        self.assertEqual(duplicate, "skipped")


class TestEndToEnd(unittest.TestCase):

    def test_complete_pipeline(self):

        with ExitStack() as stack:

            root = Path(
                stack.enter_context(
                    tempfile.TemporaryDirectory()
                )
            )

            source = root / "transactions.jsonl"
            raw = root / "raw"
            processed = root / "processed"
            quarantine = root / "quarantine"

            database = processed / "delivery.db"
            report = root / "audit_report.json"

            events = [
                sample_event("EV001"),
                sample_event("EV002"),
                sample_event("EV003"),
                sample_event("EV002"),
                sample_event("EV004", -50)
            ]

            source.write_text(
                "\n".join(
                    json.dumps(event)
                    for event in events
                ) + '\n{"event_id":\n',
                encoding="utf-8"
            )

            stack.enter_context(
                patch.multiple(
                    ingestion,
                    SOURCE_FILE=source,
                    RAW_DIR=raw
                )
            )

            stack.enter_context(
                patch.multiple(
                    validator,
                    RAW_DIR=raw,
                    PROCESSED_DIR=processed,
                    QUARANTINE_DIR=quarantine
                )
            )

            stack.enter_context(
                patch.multiple(
                    recovery,
                    INPUT_FILE=processed / "transactions.jsonl",
                    DB_PATH=database,
                    FAILURE_FILE=quarantine / "delivery_failures.jsonl"
                )
            )

            stack.enter_context(
                patch.multiple(
                    audit,
                    RAW_DIR=raw,
                    PROCESSED_FILE=processed / "transactions.jsonl",
                    QUARANTINE_FILE=quarantine / "rejected.jsonl",
                    DB_PATH=database,
                    REPORT_FILE=report
                )
            )

            stack.enter_context(
                patch("src.recovery.time.sleep")
            )

            stack.enter_context(
                redirect_stdout(io.StringIO())
            )

            ingestion.ingest_data()
            ingestion.ingest_data()

            self.assertEqual(
                len(list(raw.glob("batch_*.jsonl"))), 1
            )

            validator.run_validation()

            recovery.run_recovery(demo_failures=True)
            audit.run_audit()

            result = json.loads(report.read_text())

            self.assertEqual(
                result["pipeline_status"], "DEGRADED"
            )

            self.assertEqual(result["pending_records"], 1)

            recovery.run_recovery()
            recovery.run_recovery()
            audit.run_audit()

            result = json.loads(report.read_text())

            self.assertEqual(
                result["pipeline_status"], "HEALTHY"
            )

            self.assertEqual(result["total_records"], 6)
            self.assertEqual(result["valid_records"], 3)
            self.assertEqual(result["rejected_records"], 3)
            self.assertEqual(result["delivered_records"], 3)
            self.assertEqual(result["pending_records"], 0)

            batch = next(raw.glob("batch_*.jsonl"))

            original = batch.read_bytes()

            modified = original.replace(
                b"149.99", b"149.98", 1
            )

            self.assertNotEqual(original, modified)

            batch.write_bytes(modified)

            audit.run_audit()

            result = json.loads(report.read_text())

            self.assertEqual(
                result["pipeline_status"],
                "INTEGRITY_FAILURE"
            )


if __name__ == "__main__":
    unittest.main()
    