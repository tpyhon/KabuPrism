"""Cloudflare R2 Parquet I/O via boto3 (S3-compatible API).

Layout (docs/ARCHITECTURE.md 3.2) keeps hive-style partitions so DuckDB can prune them.
"""

from __future__ import annotations

import io
from typing import TYPE_CHECKING, Any, Literal

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import ClientError

from src.config import Settings, get_settings, require

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client


class lake_paths:
    """Object keys inside the lake bucket."""

    @staticmethod
    def prices_daily(year: int) -> str:
        return f"raw/prices_daily/year={year}/data.parquet"

    @staticmethod
    def financials(part: int = 0) -> str:
        return f"raw/financials/part_{part:03d}.parquet"

    @staticmethod
    def macro_daily() -> str:
        return "raw/macro_daily/macro.parquet"

    @staticmethod
    def feature_mart(year: int, month: int) -> str:
        return f"features/feature_mart/year={year}/month={month:02d}/features.parquet"

    @staticmethod
    def model(name: str) -> str:
        return f"models/{name}"


def _to_arrow(data: pa.Table | pd.DataFrame) -> pa.Table:
    if isinstance(data, pa.Table):
        return data
    return pa.Table.from_pandas(data, preserve_index=False)


class R2Client:
    """Thin wrapper around an S3 client bound to one bucket."""

    def __init__(self, s3: S3Client, bucket: str) -> None:
        self._s3 = s3
        self.bucket = bucket

    @classmethod
    def from_settings(cls, settings: Settings | None = None) -> R2Client:
        s = settings or get_settings()
        s3 = boto3.client(
            "s3",
            endpoint_url=require(s.r2_endpoint_url, "R2_ENDPOINT_URL"),
            aws_access_key_id=require(s.r2_access_key_id, "R2_ACCESS_KEY_ID"),
            aws_secret_access_key=require(s.r2_secret_access_key, "R2_SECRET_ACCESS_KEY"),
            region_name=s.r2_region,
        )
        return cls(s3, s.r2_bucket)

    def uri(self, key: str) -> str:
        return f"s3://{self.bucket}/{key}"

    # --- Parquet -------------------------------------------------------------

    def write_parquet(
        self,
        data: pa.Table | pd.DataFrame,
        key: str,
        compression: Literal["zstd", "snappy", "gzip", "lz4", "brotli", "none"] = "zstd",
    ) -> int:
        """Write a table as one Parquet object (overwrites). Returns bytes written."""
        buf = io.BytesIO()
        pq.write_table(_to_arrow(data), buf, compression=compression)
        body = buf.getvalue()
        self._s3.put_object(Bucket=self.bucket, Key=key, Body=body)
        return len(body)

    def read_parquet(self, key: str, columns: list[str] | None = None) -> pa.Table:
        body = self.get_bytes(key)
        return pq.read_table(io.BytesIO(body), columns=columns)

    def upsert_parquet(
        self,
        data: pa.Table | pd.DataFrame,
        key: str,
        key_columns: list[str],
    ) -> pa.Table:
        """Merge rows into an existing object, newest wins on `key_columns`.

        Lets collectors re-run a day without duplicating rows (idempotent writes).
        """
        new = _to_arrow(data)
        if self.exists(key):
            old = self.read_parquet(key)
            merged = pa.concat_tables([old, new.cast(old.schema)], promote_options="none")
            df = merged.to_pandas()
            df = df.drop_duplicates(subset=key_columns, keep="last")
            df = df.sort_values(key_columns, kind="stable").reset_index(drop=True)
            result = pa.Table.from_pandas(df, schema=old.schema, preserve_index=False)
        else:
            result = new
        self.write_parquet(result, key)
        return result

    # --- Raw objects ---------------------------------------------------------

    def put_bytes(self, key: str, body: bytes) -> None:
        self._s3.put_object(Bucket=self.bucket, Key=key, Body=body)

    def get_bytes(self, key: str) -> bytes:
        resp = self._s3.get_object(Bucket=self.bucket, Key=key)
        return resp["Body"].read()

    def upload_file(self, local_path: str, key: str) -> None:
        self._s3.upload_file(local_path, self.bucket, key)

    def download_file(self, key: str, local_path: str) -> None:
        self._s3.download_file(self.bucket, key, local_path)

    def exists(self, key: str) -> bool:
        try:
            self._s3.head_object(Bucket=self.bucket, Key=key)
        except ClientError as e:
            code = e.response.get("Error", {}).get("Code")
            if code in ("404", "NoSuchKey", "NotFound"):
                return False
            raise
        return True

    def list_keys(self, prefix: str = "") -> list[str]:
        keys: list[str] = []
        paginator = self._s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
            contents: list[Any] = list(page.get("Contents", []))
            keys.extend(obj["Key"] for obj in contents)
        return keys

    def delete(self, key: str) -> None:
        self._s3.delete_object(Bucket=self.bucket, Key=key)
