import hashlib
import json
import time
import uuid

from collections import Counter
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from threading import Lock
from unittest.mock import patch

import boto3
from moto import mock_aws

from src.aws_storage import (
    upload_batch, verify_batch,
    SOURCE_FILE, BUCKET_NAME
)

from src.aws_queue import (
    create_queues, publish_batch
)

from src.aws_state import (
    create_event_table, consume_batch, TABLE_NAME
)

from src.lambda_worker import simulate_event_source


ROOT = Path(__file__).resolve().parents[1]

REPORT_FILE = ROOT / "logs" / "cloud_demo_report.json"

DEMO_LOCK = Lock()


def create_payload(event_id, amount):

    return json.dumps({
        "event_id": event_id,
        "order_id": f"ORD{event_id[2:]}",
        "amount": amount,
        "currency": "GBP"
    }).encode("utf-8")


def object_key(payload):

    digest = hashlib.sha256(payload).hexdigest()

    return f"raw/batch_{digest}.jsonl"


def run_demo():

    with DEMO_LOCK:

        with mock_aws():

            with patch(
                "botocore.httpsession.URLLib3Session.send",
                side_effect=RuntimeError(
                    "External AWS calls disabled"
                )
            ):

                report = execute_pipeline()

        REPORT_FILE.parent.mkdir(
            parents=True, exist_ok=True
        )

        temporary = REPORT_FILE.with_suffix(".tmp")

        temporary.write_text(
            json.dumps(report, indent=4),
            encoding="utf-8"
        )

        temporary.replace(REPORT_FILE)

        return report


def execute_pipeline():

    started = time.perf_counter()

    timeline = []

    def record_stage(stage, status, detail):

        timeline.append({
            "stage": stage,
            "status": status,
            "detail": detail,
            "timestamp": datetime.now(
                timezone.utc
            ).isoformat()
        })

    session = boto3.Session(
        aws_access_key_id="testing",
        aws_secret_access_key="testing",
        region_name="us-east-1"
    )

    s3 = session.client("s3")
    sqs = session.client("sqs")
    dynamodb = session.client("dynamodb")

    s3.create_bucket(Bucket=BUCKET_NAME)

    create_event_table(dynamodb)

    main_url, dlq_url = create_queues(sqs)

    record_stage(
        "Infrastructure",
        "SUCCESS",
        "Simulated AWS resources initialised"
    )

    first_key = upload_batch(
        s3, BUCKET_NAME, SOURCE_FILE.read_bytes()
    )

    delayed = create_payload("EV006", 199)

    publish_batch(
        sqs, main_url, "JOB001",
        BUCKET_NAME, first_key
    )

    publish_batch(
        sqs, main_url, "JOB002",
        BUCKET_NAME, object_key(delayed)
    )

    first = simulate_event_source(
        sqs, s3, dynamodb, main_url
    )

    assert first["successful_messages"] == 1
    assert first["failed_messages"] == 1

    record_stage(
        "Partial batch processing",
        "WARNING",
        "One message failed because its source was missing"
    )

    upload_batch(s3, BUCKET_NAME, delayed)

    recovered = simulate_event_source(
        sqs, s3, dynamodb, main_url
    )

    assert recovered["successful_messages"] == 1

    record_stage(
        "Automatic recovery",
        "SUCCESS",
        "Delayed transaction successfully recovered"
    )

    # Replay an existing batch to test idempotency

    publish_batch(
        sqs, main_url, "JOB003",
        BUCKET_NAME, first_key
    )

    replay = consume_batch(
        sqs, s3, dynamodb, main_url
    )

    assert replay["already_stored"] == 3

    record_stage(
        "Idempotency",
        "SUCCESS",
        "Three duplicate event writes prevented"
    )

    # Demonstrate dead-letter queue recovery

    missing = create_payload("EV007", 299)

    publish_batch(
        sqs, main_url, "JOB004",
        BUCKET_NAME, object_key(missing)
    )

    retry_failures = first["failed_messages"]

    for _ in range(3):

        failed = simulate_event_source(
            sqs, s3, dynamodb, main_url
        )

        retry_failures += failed["failed_messages"]

    simulate_event_source(
        sqs, s3, dynamodb, main_url
    )

    response = sqs.receive_message(
        QueueUrl=dlq_url,
        MaxNumberOfMessages=10,
        WaitTimeSeconds=0
    )

    dead_letters = response.get("Messages", [])

    assert len(dead_letters) == 1

    record_stage(
        "Dead-letter queue",
        "WARNING",
        "Repeatedly failed message isolated"
    )

    upload_batch(s3, BUCKET_NAME, missing)

    for message in dead_letters:

        sqs.send_message(
            QueueUrl=main_url,
            MessageBody=message["Body"]
        )

        sqs.delete_message(
            QueueUrl=dlq_url,
            ReceiptHandle=message["ReceiptHandle"]
        )

    replayed = simulate_event_source(
        sqs, s3, dynamodb, main_url
    )

    assert replayed["successful_messages"] == 1

    record_stage(
        "DLQ replay",
        "SUCCESS",
        "Failed message restored and delivered"
    )

    # Retrieve actual stored data

    items = dynamodb.scan(
        TableName=TABLE_NAME
    )["Items"]

    events = sorted(
        [
            json.loads(item["payload"]["S"])
            for item in items
        ],
        key=lambda item: item["event_id"]
    )

    raw_objects = s3.list_objects_v2(
        Bucket=BUCKET_NAME,
        Prefix="raw/"
    ).get("Contents", [])

    raw_count = sum(
        len(
            verify_batch(
                s3, BUCKET_NAME, item["Key"]
            ).splitlines()
        )
        for item in raw_objects
    )

    quarantine_objects = s3.list_objects_v2(
        Bucket=BUCKET_NAME,
        Prefix="quarantine/"
    ).get("Contents", [])

    rejected = []

    for item in quarantine_objects:

        response = s3.get_object(
            Bucket=BUCKET_NAME,
            Key=item["Key"]
        )

        with closing(response["Body"]) as body:

            rejected.extend(
                json.loads(line)
                for line in body.read().splitlines()
            )

    checks = {
        "records_reconciled": (
            raw_count == len(events) + len(rejected)
        ),
        "unique_events": (
            len({event["event_id"] for event in events})
            == len(events)
        ),
        "duplicate_replay_prevented": (
            replay["stored"] == 0
        ),
        "failed_messages_recovered": (
            recovered["failed_messages"] == 0
            and replayed["failed_messages"] == 0
        )
    }

    report = {
        "run_id": str(uuid.uuid4()),
        "timestamp": datetime.now(
            timezone.utc
        ).isoformat(),
        "environment": "Simulated AWS",
        "status": (
            "HEALTHY"
            if all(checks.values())
            else "DEGRADED"
        ),
        "duration_seconds": round(
            time.perf_counter() - started, 3
        ),
        "metrics": {
            "total_records": raw_count,
            "delivered_records": len(events),
            "rejected_records": len(rejected),
            "duplicate_writes_prevented": (
                replay["already_stored"]
            ),
            "failed_attempts": retry_failures,
            "recovered_messages": (
                recovered["successful_messages"]
                + replayed["successful_messages"]
            ),
            "dlq_transfers": len(dead_letters)
        },
        "integrity_checks": checks,
        "failure_breakdown": dict(
            Counter(
                item["error"] for item in rejected
            )
        ),
        "events": events,
        "timeline": timeline
    }

    return report


if __name__ == "__main__":

    result = run_demo()

    print("\nCloudPhoenix: Integrated Demo")

    print(json.dumps(
        result["metrics"], indent=4
    ))

    print(f"Status: {result['status']}")
    