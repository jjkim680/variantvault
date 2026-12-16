"""S3-compatible Bronze storage client using boto3."""

from __future__ import annotations

from datetime import date
from typing import TYPE_CHECKING

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from variantvault.config import Settings

if TYPE_CHECKING:
    from botocore.client import BaseClient

_NOT_FOUND_CODES = {"404", "NoSuchBucket", "NoSuchKey", "NotFound"}


def _is_not_found(exc: ClientError) -> bool:
    error_code = str(exc.response.get("Error", {}).get("Code", ""))
    status_code = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
    return error_code in _NOT_FOUND_CODES or status_code == 404


def get_s3_client(settings: Settings) -> BaseClient:
    """Create a boto3 S3 client configured for path-style local S3 access."""
    return boto3.client(
        "s3",
        endpoint_url=settings.s3_endpoint_url,
        aws_access_key_id=settings.minio_root_user,
        aws_secret_access_key=settings.minio_root_password,
        region_name="us-east-1",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
        ),
    )


class BronzeStorageClient:
    """Handles idempotent bucket creation and raw payload uploads to Bronze S3 storage."""

    def __init__(self, settings: Settings, s3_client: BaseClient | None = None) -> None:
        self.settings = settings
        self.bucket_name = settings.minio_bucket_bronze
        self.client: BaseClient = s3_client if s3_client is not None else get_s3_client(settings)

    def ensure_bucket_exists(self, bucket_name: str | None = None) -> None:
        """Create the target bucket if it does not already exist."""
        target_bucket = bucket_name or self.bucket_name
        try:
            self.client.head_bucket(Bucket=target_bucket)
        except ClientError as exc:
            if not _is_not_found(exc):
                raise
            try:
                self.client.create_bucket(Bucket=target_bucket)
            except ClientError as create_exc:
                code = str(create_exc.response.get("Error", {}).get("Code", ""))
                if code not in {"BucketAlreadyOwnedByYou", "BucketAlreadyExists"}:
                    raise

    def build_object_key(self, source_name: str, partition_date: date, filename: str) -> str:
        """Format a Bronze object key as `<source_name>/dt=YYYY-MM-DD/<filename>`."""
        clean_source = source_name.strip("/")
        clean_filename = filename.lstrip("/")
        if not clean_source or not clean_filename:
            raise ValueError("source_name and filename must be non-empty.")
        return f"{clean_source}/dt={partition_date.isoformat()}/{clean_filename}"

    def object_exists(self, object_key: str) -> bool:
        """Return True if `object_key` exists in the Bronze bucket."""
        try:
            self.client.head_object(Bucket=self.bucket_name, Key=object_key)
            return True
        except ClientError as exc:
            if _is_not_found(exc):
                return False
            raise

    def upload_bytes(
        self,
        object_key: str,
        payload: bytes,
        content_type: str = "application/octet-stream",
    ) -> str:
        """Ensure the Bronze bucket exists, upload `payload`, and return its `s3://` URI."""
        self.ensure_bucket_exists()
        self.client.put_object(
            Bucket=self.bucket_name,
            Key=object_key,
            Body=payload,
            ContentType=content_type,
        )
        return f"s3://{self.bucket_name}/{object_key}"

    def download_bytes(self, object_key: str) -> bytes:
        """Download and return raw bytes for `object_key` from the Bronze bucket."""
        response = self.client.get_object(Bucket=self.bucket_name, Key=object_key)
        return response["Body"].read()
