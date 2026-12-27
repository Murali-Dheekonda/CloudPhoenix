import argparse
import json
import os
import platform
import sys
import tempfile
import time

from contextlib import ExitStack, redirect_stdout
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from src import ingestion, validator, recovery, audit


ROOT = Path(__file__).resolve().parents[1]


def generate_records(size):

    lines = []
    valid = 0
    last_valid = None

    for i in range(1, size + 1):

        event = {
            "event_id": f"EV{i:08d}",
            "order_id": f"ORD{i:08d}",
            "amount": round(10 + (i % 500) * 1.25, 2),
            "currency": "GBP"
        }

        if i % 20 == 0:

            lines.append('{"event_id":')

        elif i % 20 == 19:

            event["amount"] = -50
            lines.append(json.dumps(event))

        elif i % 20 == 18 and last_valid:

            lines.append(json.dumps(last_valid))

        else:

            last_valid = event
            lines.append(json.dumps(event))
            valid += 1

    return lines, valid


def benchmark(size):

    lines, expected_valid = generate_records(size)

    with tempfile.TemporaryDirectory() as directory:

        root = Path(directory)

        source = root / "transactions.jsonl"
        raw = root / "raw"
        processed = root / "processed"
        quarantine = root / "quarantine"
        database = processed / "delivery.db"
        report = root / "audit_report.json"

        source.write_text(
            "\n".join(lines) + "\n",
            encoding="utf-8"
        )

        durations = {}

        with ExitStack() as stack:

            stack.enter_context(patch.multiple(
                ingestion,
                SOURCE_FILE=source,
                RAW_DIR=raw
            ))

            stack.enter_context(patch.multiple(
                validator,
                RAW_DIR=raw,
                PROCESSED_DIR=processed,
                QUARANTINE_DIR=quarantine
            ))

            stack.enter_context(patch.multiple(
                recovery,
                INPUT_FILE=processed / "transactions.jsonl",
                DB_PATH=database,
                FAILURE_FILE=quarantine / "delivery_failures.jsonl"
            ))

            stack.enter_context(patch.multiple(
                audit,
                RAW_DIR=raw,
                PROCESSED_FILE=processed / "transactions.jsonl",
                QUARANTINE_FILE=quarantine / "rejected.jsonl",
                DB_PATH=database,
                REPORT_FILE=report
            ))

            output = stack.enter_context(
                open(os.devnull, "w")
            )

            stack.enter_context(redirect_stdout(output))

            stages = [
                ("ingestion", ingestion.ingest_data),
                ("validation", validator.run_validation),
                ("delivery", recovery.run_recovery),
                ("audit", audit.run_audit)
            ]

            started = time.perf_counter()

            for name, function in stages:

                stage_start = time.perf_counter()

                function()

                durations[name] = round(
                    time.perf_counter() - stage_start, 4
                )

            elapsed = time.perf_counter() - started

        result = json.loads(
            report.read_text(encoding="utf-8")
        )

        assert result["pipeline_status"] == "HEALTHY"
        assert result["total_records"] == size
        assert result["delivered_records"] == expected_valid
        assert result["rejected_records"] == size - expected_valid

        return {
            "records": size,
            "delivered": result["delivered_records"],
            "rejected": result["rejected_records"],
            "duration_seconds": round(elapsed, 4),
            "records_per_second": round(size / elapsed, 2),
            "stage_durations": durations,
            "status": result["pipeline_status"]
        }


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--records",
        type=int,
        nargs="+",
        default=[1000, 5000, 10000]
    )

    args = parser.parse_args()

    results = []

    print("CloudPhoenix Performance Benchmark")
    print("-" * 50)

    for size in args.records:

        print(f"\nTesting {size:,} records...")

        result = benchmark(size)

        results.append(result)

        print(f"Delivered: {result['delivered']:,}")
        print(f"Rejected: {result['rejected']:,}")
        print(f"Duration: {result['duration_seconds']} seconds")
        print(f"Throughput: {result['records_per_second']} records/sec")
        print(f"Status: {result['status']}")

    report = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "environment": platform.platform(),
        "python_version": sys.version.split()[0],
        "benchmark_type": "Local Python and SQLite pipeline",
        "results": results
    }

    path = ROOT / "docs" / "benchmark_results.json"

    path.parent.mkdir(parents=True, exist_ok=True)

    path.write_text(
        json.dumps(report, indent=4),
        encoding="utf-8"
    )

    print(f"\nBenchmark report saved: {path}")


if __name__ == "__main__":
    main()
