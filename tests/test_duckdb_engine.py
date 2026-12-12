from __future__ import annotations

from collections.abc import Iterator
from datetime import date
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src.config import Settings
from src.storage.duckdb_engine import (
    DuckDBEngine,
    build_pit_asof_sql,
    build_r2_secret_sql,
    quote_ident,
)


@pytest.fixture
def engine() -> Iterator[DuckDBEngine]:
    with DuckDBEngine() as e:
        yield e


# --- R2 secret -----------------------------------------------------------------


def test_r2_secret_sql_strips_scheme_and_escapes(settings: Settings) -> None:
    stmt = build_r2_secret_sql(settings)
    assert "ENDPOINT 'abc123.r2.cloudflarestorage.com'" in stmt
    assert "https://" not in stmt
    assert "SECRET 'sec''ret'" in stmt  # single quote escaped
    assert "URL_STYLE 'path'" in stmt
    assert "REGION 'auto'" in stmt


def test_r2_secret_sql_is_valid_duckdb(settings: Settings, engine: DuckDBEngine) -> None:
    """The secret statement parses and registers in DuckDB (no network needed)."""
    engine.execute(build_r2_secret_sql(settings))
    names = engine.query_df("SELECT name, type FROM duckdb_secrets()")
    assert names.to_dict("records") == [{"name": "r2", "type": "s3"}]


# --- Identifier safety ---------------------------------------------------------


@pytest.mark.parametrize("bad", ["a b", "x;DROP TABLE t", 'a"b', "1abc", ""])
def test_quote_ident_rejects_unsafe(bad: str) -> None:
    with pytest.raises(ValueError):
        quote_ident(bad)


def test_pit_sql_uses_available_from_le_predict_date() -> None:
    stmt = build_pit_asof_sql("universe", "signals")
    assert 'ASOF LEFT JOIN "signals"' in stmt
    assert 'l."predict_date" >= r."available_from"' in stmt


# --- Point-in-time ASOF join -----------------------------------------------------


def _register_pit_fixture(engine: DuckDBEngine) -> None:
    universe = pd.DataFrame(
        {
            "symbol": ["7203", "7203", "7203", "6758"],
            "predict_date": [
                date(2026, 12, 9),
                date(2026, 12, 10),
                date(2026, 12, 11),
                date(2026, 12, 11),
            ],
        }
    )
    signals = pd.DataFrame(
        {
            "symbol": ["7203", "7203", "6758"],
            # 12/10 15:30 later disclosure -> available 12/11
            "available_from": [date(2026, 12, 10), date(2026, 12, 11), date(2026, 12, 14)],
            "sentiment_score": [1, -2, 2],
        }
    )
    engine.register("universe", universe)
    engine.register("signals", signals)


def test_pit_join_never_uses_future_rows(engine: DuckDBEngine) -> None:
    _register_pit_fixture(engine)
    df = engine.pit_asof_join("universe", "signals").sort_values(["symbol", "predict_date"])
    got = {
        (r.symbol, r.predict_date.date() if hasattr(r.predict_date, "date") else r.predict_date): (
            None if pd.isna(r.sentiment_score) else int(r.sentiment_score)
        )
        for r in df.itertuples()
    }
    assert got == {
        ("7203", date(2026, 12, 9)): None,  # nothing available yet
        ("7203", date(2026, 12, 10)): 1,  # available_from == predict_date is allowed
        ("7203", date(2026, 12, 11)): -2,  # latest available wins
        ("6758", date(2026, 12, 11)): None,  # 12/14 signal is in the future
    }
    # left rows are never dropped by the join
    assert len(df) == 4


def test_pit_join_invariant_holds(engine: DuckDBEngine) -> None:
    _register_pit_fixture(engine)
    df = engine.pit_asof_join(
        "universe",
        "signals",
        right_columns=["available_from", "sentiment_score"],
        right_prefix="sig_",
    )
    matched = df.dropna(subset=["sig_available_from"])
    assert (
        pd.to_datetime(matched.sig_available_from) <= pd.to_datetime(matched.predict_date)
    ).all()
    assert set(df.columns) == {
        "symbol",
        "predict_date",
        "sig_available_from",
        "sig_sentiment_score",
    }


def test_pit_join_rejects_prefix_without_columns() -> None:
    with pytest.raises(ValueError):
        build_pit_asof_sql("a", "b", right_prefix="x_")


# --- Parquet I/O through DuckDB ---------------------------------------------------


def test_hive_partitioned_view_and_copy(engine: DuckDBEngine, tmp_path: Path) -> None:
    for year, close in [(2025, 100.0), (2026, 200.0)]:
        part = tmp_path / "prices_daily" / f"year={year}"
        part.mkdir(parents=True)
        pq.write_table(
            pa.table({"symbol": ["7203"], "date": [date(year, 1, 5)], "close": [close]}),
            part / "data.parquet",
        )

    glob = (tmp_path / "prices_daily" / "*" / "*.parquet").as_posix()
    engine.create_view_from_parquet("prices", glob)
    df = engine.query_df("SELECT year, close FROM prices WHERE year = ? ", [2026])
    assert df.to_dict("records") == [{"year": 2026, "close": 200.0}]

    out = (tmp_path / "out.parquet").as_posix()
    engine.copy_to_parquet("SELECT * FROM prices ORDER BY year", out)
    meta = pq.ParquetFile(out).metadata
    assert meta.num_rows == 2
    assert meta.row_group(0).column(0).compression == "ZSTD"


def test_query_arrow(engine: DuckDBEngine) -> None:
    table = engine.query_arrow("SELECT 1 AS x")
    assert table.column("x").to_pylist() == [1]
