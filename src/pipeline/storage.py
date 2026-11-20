"""Storage layer: the same API for local filesystem, S3-compatible stores and AWS S3.

Pipeline code never talks to boto3 or the filesystem directly, so switching from
local S3 to real AWS S3 is only a configuration change.
"""

from __future__ import annotations

import json
import logging
import shutil
from functools import cached_property
from pathlib import Path
from typing import Any

from pipeline.config import Settings, get_settings

log = logging.getLogger(__name__)


class LakeStorage:
    def __init__(self, settings: Settings | None = None):
        self.settings = settings or get_settings()

    # ---- client ---------------------------------------------------------------
    @cached_property
    def s3(self):
        import boto3

        kwargs: dict[str, Any] = {"region_name": self.settings.aws_region}
        if self.settings.s3_endpoint_url:
            kwargs["endpoint_url"] = self.settings.s3_endpoint_url
        return boto3.client("s3", **kwargs)

    @property
    def bucket(self) -> str:
        return self.settings.lake_bucket

    def _local(self, key: str) -> Path:
        return Path(self.settings.lake_root) / key

    # ---- URIs ------------------------------------------------------------------
    def spark_uri(self, key: str) -> str:
        """Path Spark should use for a key (s3a:// or s3:// on Glue, absolute path locally)."""
        if self.settings.is_local_fs:
            return str(self._local(key).resolve())
        return f"{self.settings.spark_s3_scheme}://{self.bucket}/{key}"

    # ---- operations ------------------------------------------------------------
    def ensure_bucket(self) -> None:
        if self.settings.is_local_fs:
            Path(self.settings.lake_root).mkdir(parents=True, exist_ok=True)
            return
        from botocore.exceptions import ClientError

        try:
            self.s3.head_bucket(Bucket=self.bucket)
            log.info("Bucket %s already exists", self.bucket)
        except ClientError:
            params: dict[str, Any] = {"Bucket": self.bucket}
            if self.settings.aws_region != "us-east-1" and not self.settings.s3_endpoint_url:
                params["CreateBucketConfiguration"] = {
                    "LocationConstraint": self.settings.aws_region
                }
            self.s3.create_bucket(**params)
            log.info("Created bucket %s", self.bucket)

    def exists(self, key: str) -> bool:
        if self.settings.is_local_fs:
            return self._local(key).exists()
        from botocore.exceptions import ClientError

        try:
            self.s3.head_object(Bucket=self.bucket, Key=key)
            return True
        except ClientError:
            return False

    def upload_file(self, local_path: str | Path, key: str) -> None:
        if self.settings.is_local_fs:
            target = self._local(key)
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(local_path, target)
        else:
            self.s3.upload_file(str(local_path), self.bucket, key)
        log.info("Uploaded %s -> %s", local_path, key)

    def put_json(self, key: str, payload: dict) -> None:
        body = json.dumps(payload, indent=2, default=str)
        if self.settings.is_local_fs:
            target = self._local(key)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(body)
        else:
            self.s3.put_object(
                Bucket=self.bucket, Key=key, Body=body.encode(), ContentType="application/json"
            )

    def get_json(self, key: str) -> dict:
        if self.settings.is_local_fs:
            return json.loads(self._local(key).read_text())
        obj = self.s3.get_object(Bucket=self.bucket, Key=key)
        return json.loads(obj["Body"].read())

    def list_keys(self, prefix: str) -> list[str]:
        if self.settings.is_local_fs:
            base = Path(self.settings.lake_root)
            root = base / prefix
            if not root.exists():
                return []
            return sorted(str(p.relative_to(base)) for p in root.rglob("*") if p.is_file())
        keys: list[str] = []
        paginator = self.s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
            keys.extend(obj["Key"] for obj in page.get("Contents", []))
        return sorted(keys)
