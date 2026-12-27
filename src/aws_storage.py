import hashlib

from contextlib import closing
from pathlib import Path
from unittest.mock import patch

import boto3


ROOT = Path(__file__).resolve().parents[1]

SOURCE_FILE = ROOT / "data" / "source" / "transactions.jsonl"

BUCKET_NAME = "cloudphoenix-raw-data"


def upload_batch(s3, bucket, payload):
    checksum = hashlib.sha256(payload).hexdigest()

    key = f"raw/batch_{checksum}.jsonl"

    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=payload,
        Metadata={"sha256": checksum}
    )

    return key


def verify_batch(s3, bucket, key):
    response = s3.get_object(
        Bucket=bucket,
        Key=key
    )

    with closing(response["Body"]) as body:
        payload = body.read()

    actual_hash = hashlib.sha256(payload).hexdigest()

    expected_key = f"raw/batch_{actual_hash}.jsonl"

    if key != expected_key:
        raise ValueError("Object checksum verification failed")

    return payload


def run_local_demo():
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

        s3.create_bucket(Bucket=BUCKET_NAME)

        original_data = SOURCE_FILE.read_bytes()

        key = upload_batch(
            s3, BUCKET_NAME, original_data
        )

        downloaded_data = verify_batch(
            s3, BUCKET_NAME, key
        )

        print("CloudPhoenix: Local AWS S3 integration")
        print(f"Bucket: {BUCKET_NAME}")
        print(f"Object key: {key}")
        print(f"Uploaded bytes: {len(original_data)}")
        print(f"Downloaded bytes: {len(downloaded_data)}")

        if downloaded_data == original_data:
            print("Data integrity: PASS")
        else:
            raise ValueError("Data integrity failure")

        print("Environment: Simulated AWS")
        print("Integration cost: GBP 0")


if __name__ == "__main__":
    from moto import mock_aws
    mock_aws()(run_local_demo)()
    