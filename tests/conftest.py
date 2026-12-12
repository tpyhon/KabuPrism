from __future__ import annotations

from collections.abc import Iterator

import boto3
import pytest
from moto import mock_aws
from pydantic import SecretStr

from src.config import Settings
from src.storage.r2_client import R2Client

BUCKET = "test-lake"


@pytest.fixture
def settings() -> Settings:
    return Settings(
        _env_file=None,  # type: ignore[call-arg]
        r2_endpoint_url="https://abc123.r2.cloudflarestorage.com",
        r2_access_key_id=SecretStr("AKIA_TEST"),
        r2_secret_access_key=SecretStr("sec'ret"),
        r2_bucket=BUCKET,
        supabase_db_url=SecretStr("postgresql://u:p@localhost:6543/postgres"),
    )


@pytest.fixture
def r2(monkeypatch: pytest.MonkeyPatch) -> Iterator[R2Client]:
    """R2Client backed by an in-memory S3 (moto)."""
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    with mock_aws():
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket=BUCKET)
        yield R2Client(s3, BUCKET)
