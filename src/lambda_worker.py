import hashlib
import json

from unittest.mock import patch

import boto3

from src.aws_storage import (
    upload_batch,
    SOURCE_FILE,
    BUCKET_NAME
)

from src.aws_queue import (
    create_queues,
    publish_batch
)

from src.aws_state import (
    create_event_table,
    process_batch,
    TABLE_NAME
)


def handle_records(event, s3, dynamodb):

    failures = []

    for record in event["Records"]:

        message_id = record["messageId"]

        try:
            body = json.loads(record["body"])

            result = process_batch(
                dynamodb,
                s3,
                body["bucket"],
                body["object_key"]
            )

            print(f"{body['job_id']}: Processed")
            print(json.dumps(result))

        except Exception as error:

            print(
                f"Message {message_id}: "
                f"Failed ({type(error).__name__})"
            )

            failures.append({
                "itemIdentifier": message_id
            })

    return {
        "batchItemFailures": failures
    }


def lambda_handler(event, context):

    s3 = boto3.client("s3")
    dynamodb = boto3.client("dynamodb")

    return handle_records(
        event, s3, dynamodb
    )


def simulate_event_source(sqs, s3, dynamodb, queue_url):

    response = sqs.receive_message(
        QueueUrl=queue_url,
        MaxNumberOfMessages=10,
        WaitTimeSeconds=0
    )

    messages = response.get("Messages", [])

    event = {
        "Records": [
            {
                "messageId": message["MessageId"],
                "body": message["Body"]
            }
            for message in messages
        ]
    }

    result = handle_records(
        event, s3, dynamodb
    )

    failed_ids = {
        item["itemIdentifier"]
        for item in result["batchItemFailures"]
    }

    for message in messages:

        if message["MessageId"] in failed_ids:

            # Release immediately for local testing
            sqs.change_message_visibility(
                QueueUrl=queue_url,
                ReceiptHandle=message["ReceiptHandle"],
                VisibilityTimeout=0
            )

        else:

            sqs.delete_message(
                QueueUrl=queue_url,
                ReceiptHandle=message["ReceiptHandle"]
            )

    return {
        "successful_messages": (
            len(messages) - len(failed_ids)
        ),
        "failed_messages": len(failed_ids)
    }


def run_lambda_demo():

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

        first_key = upload_batch(
            s3,
            BUCKET_NAME,
            SOURCE_FILE.read_bytes()
        )

        delayed_event = {
            "event_id": "EV006",
            "order_id": "ORD006",
            "amount": 199.00,
            "currency": "GBP"
        }

        delayed_payload = (
            json.dumps(delayed_event) + "\n"
        ).encode("utf-8")

        checksum = hashlib.sha256(
            delayed_payload
        ).hexdigest()

        delayed_key = f"raw/batch_{checksum}.jsonl"

        publish_batch(
            sqs,
            main_url,
            "JOB001",
            BUCKET_NAME,
            first_key
        )

        # Publish before the second object is available
        publish_batch(
            sqs,
            main_url,
            "JOB002",
            BUCKET_NAME,
            delayed_key
        )

        print("\nFirst Lambda-compatible invocation:")

        result = simulate_event_source(
            sqs, s3, dynamodb, main_url
        )

        print(json.dumps(result, indent=4))

        assert result["failed_messages"] == 1

        # Restore the missing source object
        upload_batch(
            s3, BUCKET_NAME, delayed_payload
        )

        print("\nRetry after source recovery:")

        result = simulate_event_source(
            sqs, s3, dynamodb, main_url
        )

        print(json.dumps(result, indent=4))

        assert result["successful_messages"] == 1
        assert result["failed_messages"] == 0

        count = dynamodb.scan(
            TableName=TABLE_NAME,
            Select="COUNT"
        )["Count"]

        print(f"\nTotal DynamoDB events: {count}")

        assert count == 4

        print("Partial batch recovery: PASS")
        print("Lambda-compatible processing: PASS")
        print("Environment: Simulated AWS")


if __name__ == "__main__":
    from moto import mock_aws
    mock_aws()(run_lambda_demo)()
    