import json

from pathlib import PurePosixPath
from unittest.mock import patch

import boto3
from botocore.exceptions import ClientError

from src.validator import validate_record

from src.aws_storage import (
    upload_batch,
    verify_batch,
    SOURCE_FILE,
    BUCKET_NAME
)

from src.aws_queue import (
    create_queues,
    publish_batch
)


TABLE_NAME = "cloudphoenix-events"


def create_event_table(dynamodb):

    dynamodb.create_table(
        TableName=TABLE_NAME,
        KeySchema=[
            {
                "AttributeName": "event_id",
                "KeyType": "HASH"
            }
        ],
        AttributeDefinitions=[
            {
                "AttributeName": "event_id",
                "AttributeType": "S"
            }
        ],
        BillingMode="PAY_PER_REQUEST"
    )


def store_event(dynamodb, record):

    event_id = record["event_id"]
    payload = json.dumps(record, sort_keys=True)

    try:
        dynamodb.put_item(
            TableName=TABLE_NAME,
            Item={
                "event_id": {"S": event_id},
                "payload": {"S": payload},
                "status": {"S": "DELIVERED"}
            },
            ConditionExpression="attribute_not_exists(#id)",
            ExpressionAttributeNames={
                "#id": "event_id"
            }
        )

        return "stored"

    except ClientError as error:

        if (
            error.response["Error"]["Code"]
            != "ConditionalCheckFailedException"
        ):
            raise

        existing = dynamodb.get_item(
            TableName=TABLE_NAME,
            Key={
                "event_id": {"S": event_id}
            },
            ConsistentRead=True
        ).get("Item")

        if not existing:
            raise RuntimeError(
                "Existing event could not be retrieved"
            )

        if existing["payload"]["S"] == payload:
            return "already_stored"

        return "conflict"


def process_batch(dynamodb, s3, bucket, key):

    payload = verify_batch(s3, bucket, key)

    seen_events = set()
    rejected = []

    summary = {
        "received": 0,
        "stored": 0,
        "already_stored": 0,
        "rejected": 0
    }

    for line_number, raw_line in enumerate(
        payload.decode("utf-8").splitlines(), 1
    ):
        summary["received"] += 1

        record, error = validate_record(
            raw_line, seen_events
        )

        if not error:
            result = store_event(dynamodb, record)

            if result == "conflict":
                error = "CONFLICTING_EVENT_ID"
            else:
                summary[result] += 1

        if error:
            summary["rejected"] += 1

            rejected.append({
                "line_number": line_number,
                "error": error,
                "raw_data": raw_line
            })

    quarantine_key = (
        f"quarantine/{PurePosixPath(key).stem}.jsonl"
    )

    quarantine_payload = "\n".join(
        json.dumps(record)
        for record in rejected
    ).encode("utf-8")

    s3.put_object(
        Bucket=bucket,
        Key=quarantine_key,
        Body=quarantine_payload
    )

    return summary


def consume_batch(sqs, s3, dynamodb, queue_url):

    response = sqs.receive_message(
        QueueUrl=queue_url,
        MaxNumberOfMessages=1,
        WaitTimeSeconds=0
    )

    messages = response.get("Messages", [])

    if not messages:
        return None

    message = messages[0]
    body = json.loads(message["Body"])

    summary = process_batch(
        dynamodb,
        s3,
        body["bucket"],
        body["object_key"]
    )

    # Acknowledge only after processing and storage succeed
    sqs.delete_message(
        QueueUrl=queue_url,
        ReceiptHandle=message["ReceiptHandle"]
    )

    return summary


def run_cloud_demo():

    session = boto3.Session(
        aws_access_key_id="testing",
        aws_secret_access_key="testing",
        region_name="us-east-1"
    )

    with patch(
        "botocore.httpsession.URLLib3Session.send",
        side_effect=RuntimeError("External AWS calls disabled")
    ):

        s3 = session.client("s3")
        sqs = session.client("sqs")
        dynamodb = session.client("dynamodb")

        s3.create_bucket(Bucket=BUCKET_NAME)

        create_event_table(dynamodb)

        main_url, dlq_url = create_queues(sqs)

        key = upload_batch(
            s3,
            BUCKET_NAME,
            SOURCE_FILE.read_bytes()
        )

        print("CloudPhoenix: Cloud Processing Demo")

        publish_batch(
            sqs, main_url, "JOB001", BUCKET_NAME, key
        )

        result = consume_batch(
            sqs, s3, dynamodb, main_url
        )

        print("\nFirst processing run:")
        print(json.dumps(result, indent=4))

        assert result["stored"] == 3
        assert result["rejected"] == 3

        # Replay the same batch
        publish_batch(
            sqs, main_url, "JOB002", BUCKET_NAME, key
        )

        result = consume_batch(
            sqs, s3, dynamodb, main_url
        )

        print("\nBatch replay:")
        print(json.dumps(result, indent=4))

        assert result["stored"] == 0
        assert result["already_stored"] == 3

        count = dynamodb.scan(
            TableName=TABLE_NAME,
            Select="COUNT"
        )["Count"]

        print(f"\nTotal DynamoDB events: {count}")

        assert count == 3

        print("Cloud pipeline integration: PASS")
        print("Environment: Simulated AWS")


if __name__ == "__main__":
    from moto import mock_aws
    mock_aws()(run_cloud_demo)()
    