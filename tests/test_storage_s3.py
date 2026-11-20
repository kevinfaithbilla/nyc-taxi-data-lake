"""The S3 code path (used for local S3 and AWS), tested against a mocked S3 with moto."""

import boto3
import pytest
from moto import mock_aws

from pipeline.config import Settings
from pipeline.storage import LakeStorage


@pytest.fixture
def s3_storage(monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    with mock_aws():
        yield LakeStorage(Settings(lake_root=None, s3_endpoint_url=None,
                                   lake_bucket="test-lake", aws_region="us-east-1"))


def test_bucket_creation_is_idempotent(s3_storage):
    s3_storage.ensure_bucket()
    s3_storage.ensure_bucket()
    names = [b["Name"] for b in boto3.client("s3").list_buckets()["Buckets"]]
    assert names == ["test-lake"]


def test_upload_exists_and_json_roundtrip(s3_storage, tmp_path):
    s3_storage.ensure_bucket()
    f = tmp_path / "x.csv"
    f.write_text("a,b\n1,2\n")
    s3_storage.upload_file(f, "raw/reference/x.csv")
    assert s3_storage.exists("raw/reference/x.csv")
    assert not s3_storage.exists("raw/reference/missing.csv")

    s3_storage.put_json("_pipeline_metrics/runs/m.json", {"rows": 3})
    assert s3_storage.get_json("_pipeline_metrics/runs/m.json") == {"rows": 3}
    assert s3_storage.list_keys("raw/") == ["raw/reference/x.csv"]


def test_spark_uri_uses_s3a(s3_storage):
    assert s3_storage.spark_uri("processed/a") == "s3a://test-lake/processed/a"
