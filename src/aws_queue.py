import json

from unittest.mock import patch

import boto3

from src.aws_storage import (
    upload_batch,
    verify_batch,
    SOURCE_FILE,
    BUCKET_NAME
)


def create_queues(sqs):
    dlq_url = sqs.create_queue(
        QueueName="cloudphoenix-dead-letter"
    )["QueueUrl"]

    dlq_arn = sqs.get_queue_attributes(
        QueueUrl=dlq_url,
        AttributeNames=["QueueArn"]
    )["Attributes"]["QueueArn"]

    main_url = sqs.create_queue(
        QueueName="cloudphoenix-processing",
        Attributes={
            "VisibilityTimeout": "30",
            "RedrivePolicy": json.dumps({
                "deadLetterTargetArn": dlq_arn,
                "maxReceiveCount": 3
            })
        }
    )["QueueUrl"]

    return main_url, dlq_url


def publish_batch(sqs, queue_url, job_id, bucket, key):

    message = {
        "job_id": job_id,
        "bucket": bucket,
        "object_key": key
    }

    sqs.send_message(
        QueueUrl=queue_url,
        MessageBody=json.dumps(message)
    )

    print(f"{job_id}: Published to SQS")


def process_message(
    sqs, s3, queue_url, simulate_failure=False
):
    response = sqs.receive_message(
        QueueUrl=queue_url,
        MaxNumberOfMessages=1,
        WaitTimeSeconds=0
    )

    messages = response.get("Messages", [])

    if not messages:
        return "empty"

    message = messages[0]
    body = json.loads(message["Body"])

    job_id = body["job_id"]
    receipt = message["ReceiptHandle"]

    if simulate_failure:
        print(f"{job_id}: Simulated processing failure")

        # Immediate release for local demonstration only
        sqs.change_message_visibility(
            QueueUrl=queue_url,
            ReceiptHandle=receipt,
            VisibilityTimeout=0
        )

        return "retry"

    payload = verify_batch(
        s3,
        body["bucket"],
        body["object_key"]
    )

    print(f"{job_id}: Verified {len(payload)} bytes")

    sqs.delete_message(
        QueueUrl=queue_url,
        ReceiptHandle=receipt
    )

    print(f"{job_id}: Message acknowledged")

    return "success"


def run_queue_demo():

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

        s3.create_bucket(Bucket=BUCKET_NAME)

        key = upload_batch(
            s3,
            BUCKET_NAME,
            SOURCE_FILE.read_bytes()
        )

        main_url, dlq_url = create_queues(sqs)

        print("CloudPhoenix: AWS SQS Simulation")
        print("-" * 40)

        # Successful message processing
        publish_batch(
            sqs,
            main_url,
            "JOB001",
            BUCKET_NAME,
            key
        )

        result = process_message(sqs, s3, main_url)

        assert result == "success"

        # Repeated processing failure
        publish_batch(
            sqs,
            main_url,
            "JOB002",
            BUCKET_NAME,
            key
        )

        for attempt in range(1, 4):
            print(f"\nProcessing attempt: {attempt}")

            result = process_message(
                sqs,
                s3,
                main_url,
                simulate_failure=True
            )

            assert result == "retry"

        # Trigger redrive after the maximum receive count
        result = process_message(
            sqs,
            s3,
            main_url,
            simulate_failure=True
        )

        assert result == "empty"

        # Inspect the Dead-Letter Queue
        response = sqs.receive_message(
            QueueUrl=dlq_url,
            MaxNumberOfMessages=1,
            WaitTimeSeconds=0
        )

        failed_messages = response.get("Messages", [])

        print("\nDead-Letter Queue Report")

        for message in failed_messages:
            body = json.loads(message["Body"])
            print(f"Failed job: {body['job_id']}")

        print(f"DLQ messages: {len(failed_messages)}")

        assert len(failed_messages) == 1

        print("SQS and DLQ integration: PASS")
        print("Environment: Simulated AWS")


if __name__ == "__main__":
    from moto import mock_aws
    mock_aws()(run_queue_demo)()
    