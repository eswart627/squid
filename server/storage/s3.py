from functools import lru_cache
from pathlib import PurePosixPath
from uuid import uuid4

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError

from server.core.config import settings

# Path-style addressing + s3v4 signing are required for MinIO compatibility
# (e.g. http://localhost:9000/bucket/key instead of http://bucket.localhost:9000/key).
_s3_config = Config(
    signature_version="s3v4",
    s3={"addressing_style": "path"},
)


@lru_cache(maxsize=1)
def _get_client():
    """Create and reuse a single boto3 S3 client across requests."""
    return boto3.client(
        "s3",
        endpoint_url=settings.s3_endpoint_url,
        aws_access_key_id=settings.s3_access_key,
        aws_secret_access_key=settings.s3_secret_key,
        region_name=settings.s3_region,
        config=_s3_config,
    )


def ensure_buckets() -> None:
    """Ensure both configured input and result buckets exist at server startup."""
    ensure_bucket(settings.s3_inputs_bucket)
    ensure_bucket(settings.s3_results_bucket)


def ensure_bucket(bucket: str) -> None:
    """Create the given S3/MinIO bucket if it does not exist yet."""
    client = _get_client()
    try:
        client.head_bucket(Bucket=bucket)
    except ClientError as exc:
        code = str(exc.response.get("Error", {}).get("Code", ""))
        if code in ("404", "NoSuchBucket", "NotFound"):
            client.create_bucket(Bucket=bucket)
        else:
            raise


def input_object_key(filename: str) -> str:
    """Build a unique server-controlled key for a client-uploaded input artifact."""
    safe_name = PurePosixPath(filename.replace("\\", "/")).name or "payload.bin"
    return f"inputs/{uuid4()}/{safe_name}"


def result_object_key(job_id: str, lease_token: str) -> str:
    """Build a per-attempt result key so a stale worker cannot overwrite a retry."""
    return f"jobs/{job_id}/{lease_token}.json"


def create_presigned_upload_url(
    bucket: str,
    object_key: str,
    content_type: str = "application/json",
) -> str:
    """Return a short-lived signed PUT URL for uploading one exact object key."""
    client = _get_client()
    return client.generate_presigned_url(
        ClientMethod="put_object",
        Params={
            "Bucket": bucket,
            "Key": object_key,
            "ContentType": content_type,
        },
        ExpiresIn=settings.s3_presign_expires_seconds,
    )


def create_presigned_download_url(bucket: str, object_key: str) -> str:
    """Return a short-lived signed GET URL for downloading one exact object key."""
    client = _get_client()
    return client.generate_presigned_url(
        ClientMethod="get_object",
        Params={
            "Bucket": bucket,
            "Key": object_key,
        },
        ExpiresIn=settings.s3_presign_expires_seconds,
    )


def get_object_size(bucket: str, object_key: str) -> int | None:
    """Verify an object exists in MinIO/S3 and return its authoritative byte size."""
    client = _get_client()
    try:
        response = client.head_object(Bucket=bucket, Key=object_key)
    except ClientError as exc:
        code = str(exc.response.get("Error", {}).get("Code", ""))
        if code in ("404", "NoSuchKey", "NotFound"):
            return None
        raise
    return int(response["ContentLength"])
