import os
import time

import boto3
from botocore.exceptions import ClientError


client = boto3.client(
    "s3",
    endpoint_url=os.environ["MINIO_ENDPOINT"],
    aws_access_key_id=os.environ["MINIO_ROOT_USER"],
    aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
    region_name="us-east-1",
)
bucket = os.environ.get("MINIO_BUCKET", "warehouse")

for attempt in range(12):
    try:
        client.head_bucket(Bucket=bucket)
        print(f"Bucket {bucket!r} already exists", flush=True)
        break
    except ClientError as error:
        status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        code = error.response.get("Error", {}).get("Code")
        if status == 404 or code in ("404", "NoSuchBucket"):
            client.create_bucket(Bucket=bucket)
            print(f"Bucket {bucket!r} created", flush=True)
            break
        if attempt == 11:
            raise
        time.sleep(2)
