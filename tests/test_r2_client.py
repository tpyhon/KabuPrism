from __future__ import annotations

import io
from datetime import date

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src.config import MissingSettingError, Settings
from src.storage.r2_client import R2Client, lake_paths


def _prices() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "symbol": ["7203", "6758"],
            "date": [date(2026, 12, 10), date(2026, 12, 10)],
            "close": [2900.0, 3400.5],
            "volume": [1_000_000, 500_000],
        }
    )


def test_lake_paths_are_hive_partitioned() -> None:
    assert lake_paths.prices_daily(2026) == "raw/prices_daily/year=2026/data.parquet"
    assert lake_paths.feature_mart(2026, 3) == (
        "features/feature_mart/year=2026/month=03/features.parquet"
    )
    assert lake_paths.financials(7) == "raw/financials/part_007.parquet"
    assert lake_paths.model("lgbm_alpha_5d_latest.txt") == "models/lgbm_alpha_5d_latest.txt"


def test_parquet_roundtrip_from_pandas(r2: R2Client) -> None:
    key = lake_paths.prices_daily(2026)
    size = r2.write_parquet(_prices(), key)
    assert size > 0

    table = r2.read_parquet(key)
    assert table.num_rows == 2
    assert table.column("symbol").to_pylist() == ["7203", "6758"]
    assert table.column("date").to_pylist()[0] == date(2026, 12, 10)

    only_close = r2.read_parquet(key, columns=["close"])
    assert only_close.column_names == ["close"]


def test_parquet_is_zstd_compressed(r2: R2Client) -> None:
    key = "raw/macro_daily/macro.parquet"
    r2.write_parquet(pa.table({"x": list(range(100))}), key)
    meta = pq.ParquetFile(io.BytesIO(r2.get_bytes(key))).metadata
    assert meta.row_group(0).column(0).compression == "ZSTD"


def test_exists_list_delete(r2: R2Client) -> None:
    assert not r2.exists("raw/a.parquet")
    r2.put_bytes("raw/a.parquet", b"x")
    r2.put_bytes("raw/b.parquet", b"y")
    r2.put_bytes("models/m.txt", b"z")

    assert r2.exists("raw/a.parquet")
    assert sorted(r2.list_keys("raw/")) == ["raw/a.parquet", "raw/b.parquet"]

    r2.delete("raw/a.parquet")
    assert not r2.exists("raw/a.parquet")


def test_upsert_parquet_is_idempotent_and_newest_wins(r2: R2Client) -> None:
    key = lake_paths.prices_daily(2026)
    r2.upsert_parquet(_prices(), key, key_columns=["symbol", "date"])
    # re-running the same day must not duplicate rows
    r2.upsert_parquet(_prices(), key, key_columns=["symbol", "date"])
    assert r2.read_parquet(key).num_rows == 2

    corrected = pd.DataFrame(
        {
            "symbol": ["7203", "7203"],
            "date": [date(2026, 12, 10), date(2026, 12, 11)],
            "close": [2950.0, 3000.0],
            "volume": [1_100_000, 900_000],
        }
    )
    result = r2.upsert_parquet(corrected, key, key_columns=["symbol", "date"])
    assert result.num_rows == 3

    df = r2.read_parquet(key).to_pandas()
    row = df[(df.symbol == "7203") & (df.date == date(2026, 12, 10))]
    assert row.close.item() == 2950.0
    # schema (date32) is preserved through the merge
    assert r2.read_parquet(key).schema.field("date").type == pa.date32()


def test_file_upload_download(r2: R2Client, tmp_path: pytest.TempPathFactory) -> None:
    src = tmp_path / "model.txt"  # type: ignore[operator]
    src.write_text("tree")
    r2.upload_file(str(src), lake_paths.model("m.txt"))
    dst = tmp_path / "out.txt"  # type: ignore[operator]
    r2.download_file(lake_paths.model("m.txt"), str(dst))
    assert dst.read_text() == "tree"


def test_from_settings_requires_credentials() -> None:
    empty = Settings(_env_file=None)  # type: ignore[call-arg]
    with pytest.raises(MissingSettingError, match="R2_ENDPOINT_URL"):
        R2Client.from_settings(empty)


def test_from_settings_builds_client(settings: Settings) -> None:
    client = R2Client.from_settings(settings)
    assert client.bucket == "test-lake"
    assert client.uri("raw/x.parquet") == "s3://test-lake/raw/x.parquet"
