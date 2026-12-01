"""SnowflakeWarehouse against a fake connector (no live Snowflake account)."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pyarrow as pa
import pytest

from gfn_pipeline.config import Settings
from gfn_pipeline.schemas import CTL_PIPELINE_RUN, DIM_COUNTRY, FCT_FOOTPRINT
from gfn_pipeline.snowflake_warehouse import SnowflakeWarehouse
from gfn_pipeline.warehouse import LoadResult, get_warehouse


class FakeCursor:
    """Records (statement, binds); returns canned results for the count and the MERGE."""

    def __init__(self, log: list[tuple[str, Any]], counts: tuple, merged: tuple) -> None:
        self.log, self.counts, self.merged, self.last = log, counts, merged, ""

    def execute(self, sql: str, params: Any = None) -> None:
        self.log.append((sql, params))
        self.last = sql

    def executemany(self, sql: str, seq: list[dict[str, Any]]) -> None:
        self.log.append((sql, list(seq)))

    def fetchone(self) -> tuple:
        if "AS rows_in" in self.last:
            return self.counts
        if self.last.startswith("MERGE"):
            return self.merged
        return (0,)

    def fetchall(self) -> list[tuple]:
        return [(2,), (5001,)]


class FakeConnection:
    def __init__(self, counts: tuple = (157, 2, 1), merged: tuple = (2, 1)) -> None:
        self.log: list[tuple[str, Any]] = []
        self.counts, self.merged = counts, merged

    def cursor(self) -> FakeCursor:
        return FakeCursor(self.log, self.counts, self.merged)


def first_words(log: list[tuple[str, Any]]) -> list[str]:
    return [" ".join(sql.split()[:2]) for sql, _ in log]


def test_load_runs_one_transaction_with_binds_and_returns_counts() -> None:
    con = FakeConnection()
    wh = SnowflakeWarehouse(lambda: con)

    result = wh.load(DIM_COUNTRY, pa.table({}), run_id="run1", source_file="ignored")

    assert result == LoadResult(rows_in=157, rows_inserted=2, rows_updated=1)
    assert first_words(con.log) == [
        "BEGIN",
        "TRUNCATE TABLE",
        "COPY INTO",
        "SELECT COUNT(*)",
        "MERGE INTO",
        "COMMIT",
    ]
    binds = {"run_id": "run1", "file_pattern": ".*/run_id=run1/dim_country[.]parquet"}
    copy_sql, copy_params = con.log[2]
    assert "FROM @staging.gfn_stage/gfn/dim_country/" in copy_sql
    assert copy_params == binds
    assert con.log[3][1] == binds and con.log[4][1] == binds  # count and MERGE: this run only
    assert con.log[0][1] is None  # no binds where there are no placeholders


def test_fact_load_recreates_view_after_commit() -> None:
    con = FakeConnection(counts=(10, 10, 0), merged=(10, 0))
    SnowflakeWarehouse(lambda: con).load(FCT_FOOTPRINT, pa.table({}), run_id="r")
    assert first_words(con.log)[-2] == "COMMIT"
    assert "CREATE OR REPLACE VIEW core.vw_carbon_by_country_year" in con.log[-1][0]


def test_count_mismatch_rolls_back() -> None:
    con = FakeConnection(counts=(157, 2, 1), merged=(3, 1))
    with pytest.raises(RuntimeError, match="MERGE wrote 3\\+1"):
        SnowflakeWarehouse(lambda: con).load(DIM_COUNTRY, pa.table({}), run_id="run1")
    assert first_words(con.log)[-1] == "ROLLBACK"
    assert "COMMIT" not in first_words(con.log)


def test_ctl_pipeline_run_is_merged_through_a_temp_table() -> None:
    con = FakeConnection()
    rows = pa.Table.from_pylist(
        [
            {
                "run_id": "r",
                "step": "extract",
                "entity": "types",
                "status": "SUCCESS",
                "started_at": datetime.now(UTC),
                "rows_out": 8,
            },
        ],
        schema=CTL_PIPELINE_RUN.schema,
    )
    assert SnowflakeWarehouse(lambda: con).load(CTL_PIPELINE_RUN, rows) is None
    assert first_words(con.log) == ["CREATE OR", "INSERT INTO", "MERGE INTO"]
    inserted = con.log[1][1]
    assert len(inserted) == 1 and inserted[0]["rows_out"] == 8


def test_get_warehouse_on_aws_does_not_connect_until_used() -> None:
    wh = get_warehouse(Settings(env="aws"))
    assert isinstance(wh, SnowflakeWarehouse)
    assert wh._connection is None
