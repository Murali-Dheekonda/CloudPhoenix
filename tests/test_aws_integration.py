import hashlib
import io
import json
import unittest

from contextlib import ExitStack, redirect_stdout
from unittest.mock import patch

import boto3
from moto import mock_aws

from src.aws_storage import (
    upload_batch,
    verify_batch,
    SOURCE_FILE,
    BUCKET_NAME
)

from src.aws_queue import (
    create_queues,
    publish_batch,
    process_message
)

from src.aws_state import (
    create_event_table,
    store_event,
    consume_batch,
    TABLE_NAME
)

from src.lambda_worker import simulate_event_source


class TestAWSIntegration(unittest.TestCase):

    def setUp(self):

        stack = ExitStack()
        self.addCleanup(stack.close)

        stack.enter_context(mock_aws())

        stack.enter_context(
            patch(
                "botocore.httpsession.URLLib3Session.send",
                side_effect=RuntimeError(
                    "External AWS calls disabled"
                )
            )
        )

        stack.enter_context(
            redirect_stdout(io.StringIO())
        )

        session = boto3.Session(
            aws_access_key_id="testing",
            aws_secret_access_key="testing",
            region_name="us-east-1"
        )

        self.s3 = session.client("s3")
        self.sqs = session.client("sqs")
        self.dynamodb = session.client("dynamodb")

        self.s3.create_bucket(
            Bucket=BUCKET_NAME
        )

        create_event_table(self.dynamodb)

        self.main_url, self.dlq_url = create_queues(
            self.sqs
        )

    def test_s3_integrity_violation(self):

        payload = b"original data"

        key = upload_batch(
            self.s3, BUCKET_NAME, payload
        )

        self.assertEqual(
            verify_batch(self.s3, BUCKET_NAME, key),
            payload
        )

        # Deliberately modify the stored object
        self.s3.put_object(
            Bucket=BUCKET_NAME,
            Key=key,
            Body=b"modified data"
        )

        with self.assertRaises(ValueError):
            verify_batch(
                self.s3, BUCKET_NAME, key
            )

    def test_dynamodb_conflicting_event(self):

        record = {
            "event_id": "EV001",
            "order_id": "ORD001",
            "amount": 100,
            "currency": "GBP"
        }

        first = store_event(
            self.dynamodb, record
        )

        repeated = store_event(
            self.dynamodb, record
        )

        modified = dict(record)
        modified["amount"] = 999

        conflict = store_event(
            self.dynamodb, modified
        )

        self.assertEqual(first, "stored")
        self.assertEqual(repeated, "already_stored")
        self.assertEqual(conflict, "conflict")

        existing = self.dynamodb.get_item(
            TableName=TABLE_NAME,
            Key={
                "event_id": {"S": "EV001"}
            }
        )["Item"]

        saved = json.loads(
            existing["payload"]["S"]
        )

        self.assertEqual(saved["amount"], 100)

    def test_sqs_dead_letter_queue(self):

        key = upload_batch(
            self.s3,
            BUCKET_NAME,
            b"test data"
        )

        publish_batch(
            self.sqs,
            self.main_url,
            "JOB001",
            BUCKET_NAME,
            key
        )

        for _ in range(3):

            result = process_message(
                self.sqs,
                self.s3,
                self.main_url,
                simulate_failure=True
            )

            self.assertEqual(result, "retry")

        result = process_message(
            self.sqs,
            self.s3,
            self.main_url,
            simulate_failure=True
        )

        self.assertEqual(result, "empty")

        response = self.sqs.receive_message(
            QueueUrl=self.dlq_url,
            WaitTimeSeconds=0
        )

        messages = response.get("Messages", [])

        self.assertEqual(len(messages), 1)

        body = json.loads(messages[0]["Body"])

        self.assertEqual(body["job_id"], "JOB001")

    def test_complete_cloud_pipeline(self):

        key = upload_batch(
            self.s3,
            BUCKET_NAME,
            SOURCE_FILE.read_bytes()
        )

        publish_batch(
            self.sqs,
            self.main_url,
            "JOB001",
            BUCKET_NAME,
            key
        )

        result = consume_batch(
            self.sqs,
            self.s3,
            self.dynamodb,
            self.main_url
        )

        self.assertEqual(result["received"], 6)
        self.assertEqual(result["stored"], 3)
        self.assertEqual(result["rejected"], 3)

        # Replay the same source batch
        publish_batch(
            self.sqs,
            self.main_url,
            "JOB002",
            BUCKET_NAME,
            key
        )

        replay = consume_batch(
            self.sqs,
            self.s3,
            self.dynamodb,
            self.main_url
        )

        self.assertEqual(replay["stored"], 0)
        self.assertEqual(replay["already_stored"], 3)

        count = self.dynamodb.scan(
            TableName=TABLE_NAME,
            Select="COUNT"
        )["Count"]

        self.assertEqual(count, 3)

    def test_lambda_partial_batch_recovery(self):

        first_key = upload_batch(
            self.s3,
            BUCKET_NAME,
            SOURCE_FILE.read_bytes()
        )

        delayed_event = {
            "event_id": "EV006",
            "order_id": "ORD006",
            "amount": 199,
            "currency": "GBP"
        }

        payload = json.dumps(
            delayed_event
        ).encode("utf-8")

        checksum = hashlib.sha256(
            payload
        ).hexdigest()

        missing_key = f"raw/batch_{checksum}.jsonl"

        publish_batch(
            self.sqs,
            self.main_url,
            "JOB001",
            BUCKET_NAME,
            first_key
        )

        publish_batch(
            self.sqs,
            self.main_url,
            "JOB002",
            BUCKET_NAME,
            missing_key
        )

        result = simulate_event_source(
            self.sqs,
            self.s3,
            self.dynamodb,
            self.main_url
        )

        self.assertEqual(
            result["successful_messages"], 1
        )

        self.assertEqual(
            result["failed_messages"], 1
        )

        upload_batch(
            self.s3, BUCKET_NAME, payload
        )

        recovered = simulate_event_source(
            self.sqs,
            self.s3,
            self.dynamodb,
            self.main_url
        )

        self.assertEqual(
            recovered["successful_messages"], 1
        )

        self.assertEqual(
            recovered["failed_messages"], 0
        )

        count = self.dynamodb.scan(
            TableName=TABLE_NAME,
            Select="COUNT"
        )["Count"]

        self.assertEqual(count, 4)


if __name__ == "__main__":
    unittest.main()
    