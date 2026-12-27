"""Configurable, isolated AWS simulation using the existing pipeline worker."""

import json
import time
import uuid
from collections import Counter
from contextlib import closing
from datetime import datetime, timezone
from unittest.mock import patch

import boto3
from moto import mock_aws
from pydantic import BaseModel, ConfigDict, Field

from src.aws_queue import create_queues, publish_batch
from src.aws_state import create_event_table, consume_batch, TABLE_NAME
from src.aws_storage import upload_batch, verify_batch, BUCKET_NAME
from src.demo_service import DEMO_LOCK, object_key, REPORT_FILE
from src.lambda_worker import simulate_event_source


class PipelineConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    records: int = Field(default=100, ge=100, le=10000, strict=True)
    duplicate_percent: int = Field(default=5, ge=0, le=30, strict=True)
    invalid_percent: int = Field(default=10, ge=0, le=30, strict=True)
    failure_percent: int = Field(default=5, ge=0, le=30, strict=True)


def encode_rows(rows):
    return ("\n".join(json.dumps(row) for row in rows) + "\n").encode("utf-8")


def generate_workload(config):
    """Build disjoint invalid/duplicate inputs and two delayed source batches.

    Percentages use integer floor; failures apply to valid unique records.
    Duplicates and their originals always share a batch so validation rejects
    the extra copies instead of treating them as an idempotent batch replay.
    """
    duplicates = config.records * config.duplicate_percent // 100
    invalid = config.records * config.invalid_percent // 100
    valid = config.records - duplicates - invalid
    delayed = valid * config.failure_percent // 100
    valid_rows = [
        {"event_id": f"EV{i:06d}", "order_id": f"ORD{i:06d}",
         "amount": round(10 + (i * 137 % 49000) / 100, 2), "currency": "GBP"}
        for i in range(1, valid + 1)
    ]
    normal = valid_rows[:valid - delayed]
    recovery_rows = valid_rows[valid - delayed:]
    # A small independent original batch is replayed, bounding replay overhead.
    probe_size = min(25, max(1, len(normal) // 4))
    probe = normal[:probe_size]
    normal = normal[probe_size:]
    main = list(normal)
    main.extend(dict(normal[i % len(normal)]) for i in range(duplicates))
    main.extend({"event_id": f"BAD{i:06d}", "order_id": f"BADORD{i:06d}",
                 "amount": -10, "currency": "GBP"} for i in range(1, invalid + 1))
    # Single failed record uses retry; larger failures demonstrate both paths.
    split = (delayed + 1) // 2
    return {
        "probe": probe,
        "main": main,
        "retry": recovery_rows[:split],
        "dlq": recovery_rows[split:],
        "expected": {row["event_id"]: row for row in valid_rows},
        "duplicate_count": duplicates,
        "invalid_count": invalid,
    }


def require_result(result, successful, failed, stage):
    if result != {"successful_messages": successful, "failed_messages": failed}:
        raise RuntimeError(f"Unexpected {stage} result: {result}")


def execute_custom(config):
    started = time.perf_counter()
    timeline = []

    def stage(name, detail, status="SUCCESS"):
        timeline.append({"stage": name, "status": status, "detail": detail,
                         "timestamp": datetime.now(timezone.utc).isoformat()})

    workload = generate_workload(config)
    session = boto3.Session(aws_access_key_id="testing", aws_secret_access_key="testing",
                            region_name="us-east-1")
    s3 = session.client("s3")
    sqs = session.client("sqs")
    dynamodb = session.client("dynamodb")
    s3.create_bucket(Bucket=BUCKET_NAME)
    create_event_table(dynamodb)
    main_url, dlq_url = create_queues(sqs)
    stage("Infrastructure", "Isolated simulated AWS resources initialised")

    keys = {}
    payloads = {name: encode_rows(workload[name]) for name in ("probe", "main", "retry", "dlq")
                if workload[name]}

    def upload(name):
        keys[name] = upload_batch(s3, BUCKET_NAME, payloads[name])
        return keys[name]

    def publish(name, key):
        publish_batch(sqs, main_url, f"CUSTOM-{name.upper()}", BUCKET_NAME, key)

    for name in ("probe", "main"):
        publish(name, upload(name))
    if "retry" in payloads:
        publish("retry", object_key(payloads["retry"]))

    first = simulate_event_source(sqs, s3, dynamodb, main_url)
    require_result(first, 2, int("retry" in payloads), "initial processing")
    failed_attempts = first["failed_messages"]
    recovered_messages = 0
    dlq_transfers = 0
    stage("Data validation", f"Two original batches processed; {first['failed_messages']} delayed-source message failed",
          "WARNING" if first["failed_messages"] else "SUCCESS")

    if "retry" in payloads:
        upload("retry")
        result = simulate_event_source(sqs, s3, dynamodb, main_url)
        require_result(result, 1, 0, "automatic recovery")
        recovered_messages += result["successful_messages"]
        stage("Automatic recovery", f"Missing source restored; {len(workload['retry']):,} records reprocessed")

    # Exercise the same conditional-write implementation as the fixed demo.
    publish("replay", keys["probe"])
    replay = consume_batch(sqs, s3, dynamodb, main_url)
    if replay is None:
        raise RuntimeError("Replay message was not received")
    stage("Idempotency", f"Replayed {replay['received']} original records; {replay['already_stored']} duplicate writes prevented")

    if "dlq" in payloads:
        publish("dlq", object_key(payloads["dlq"]))
        for _ in range(3):
            result = simulate_event_source(sqs, s3, dynamodb, main_url)
            require_result(result, 0, 1, "DLQ retry")
            failed_attempts += result["failed_messages"]
        require_result(simulate_event_source(sqs, s3, dynamodb, main_url), 0, 0, "redrive")
        messages = sqs.receive_message(QueueUrl=dlq_url, MaxNumberOfMessages=10,
                                       WaitTimeSeconds=0).get("Messages", [])
        if len(messages) != 1:
            raise RuntimeError("Expected one dead-letter message")
        dlq_transfers = len(messages)
        stage("Dead-letter queue", "One repeatedly failed batch isolated after three attempts", "WARNING")
        upload("dlq")
        for message in messages:
            sqs.send_message(QueueUrl=main_url, MessageBody=message["Body"])
            sqs.delete_message(QueueUrl=dlq_url, ReceiptHandle=message["ReceiptHandle"])
        result = simulate_event_source(sqs, s3, dynamodb, main_url)
        require_result(result, 1, 0, "DLQ replay")
        recovered_messages += result["successful_messages"]
        stage("DLQ replay", f"Restored failed batch; {len(workload['dlq']):,} records reprocessed")

    # Read actual stored state. Scan pagination matters for larger workloads.
    events = []
    scan_kwargs = {"TableName": TABLE_NAME, "ConsistentRead": True}
    while True:
        page = dynamodb.scan(**scan_kwargs)
        events.extend(json.loads(item["payload"]["S"]) for item in page["Items"])
        if not page.get("LastEvaluatedKey"):
            break
        scan_kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]
    events.sort(key=lambda item: item["event_id"])

    # Reconcile checksum-verified original inputs and actual quarantine output.
    raw_count = 0
    rejected = []
    for name, key in keys.items():
        raw_count += len(verify_batch(s3, BUCKET_NAME, key).splitlines())
        quarantine_key = "quarantine/" + key.split("/")[-1]
        response = s3.get_object(Bucket=BUCKET_NAME, Key=quarantine_key)
        with closing(response["Body"]) as body:
            rejected.extend({**json.loads(line), "batch": name} for line in body.read().splitlines())
    failure_breakdown = Counter(item["error"] for item in rejected)
    actual = {row["event_id"]: row for row in events}
    expected = workload["expected"]
    delayed_rows = workload["retry"] + workload["dlq"]
    recovered_records = sum(actual.get(row["event_id"]) == row for row in delayed_rows)
    expected_messages = int(bool(workload["retry"])) + int(bool(workload["dlq"]))
    checks = {
        "records_reconciled": raw_count == config.records == len(events) + len(rejected),
        "unique_events": len(actual) == len(events),
        "payload_integrity": actual == expected,
        "quarantine_matches_inputs": failure_breakdown == Counter({"DUPLICATE_EVENT": workload["duplicate_count"],
                                                                   "INVALID_AMOUNT": workload["invalid_count"]}),
        "duplicate_replay_prevented": replay["stored"] == 0 and replay["rejected"] == 0
                                       and replay["already_stored"] == len(workload["probe"]),
        "failed_messages_recovered": recovered_messages == expected_messages and recovered_records == len(delayed_rows),
    }
    stage("Integrity audit", "Compared original inputs with stored events and quarantine records",
          "SUCCESS" if all(checks.values()) else "WARNING")
    elapsed = time.perf_counter() - started
    return {
        "run_id": str(uuid.uuid4()), "timestamp": datetime.now(timezone.utc).isoformat(),
        "environment": "Simulated AWS", "mode": "custom", "configuration": config.model_dump(),
        "status": "HEALTHY" if all(checks.values()) else "DEGRADED", "duration_seconds": round(elapsed, 3),
        "metrics": {"total_records": raw_count, "delivered_records": len(events), "rejected_records": len(rejected),
                    "duplicate_writes_prevented": replay["already_stored"], "failed_attempts": failed_attempts,
                    "recovered_messages": recovered_messages, "recovered_records": recovered_records,
                    "dlq_transfers": dlq_transfers, "records_per_second": round(raw_count / max(elapsed, 1e-9), 2)},
        "integrity_checks": checks, "failure_breakdown": dict(failure_breakdown), "events": events,
        "rejected_events": rejected, "timeline": timeline,
    }


def run_custom(config):
    # Moto and the network blockade are process-global. Share the existing
    # demo lock so custom and fixed runs cannot interfere with one another.
    with DEMO_LOCK:
        with mock_aws(), patch("botocore.httpsession.URLLib3Session.send",
                               side_effect=RuntimeError("External AWS calls disabled")):
            report = execute_custom(config)
        REPORT_FILE.parent.mkdir(parents=True, exist_ok=True)
        temporary = REPORT_FILE.with_suffix(".tmp")
        temporary.write_text(json.dumps(report, indent=4), encoding="utf-8")
        temporary.replace(REPORT_FILE)
        return report
