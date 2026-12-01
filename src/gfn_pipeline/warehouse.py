"""Warehouse adapters. Locally DuckDB; on AWS, Snowpipe + MERGE in Snowflake (sql/snowflake/)."""

from __future__ import annotations

from pathlib import Path
from typing import Protocol

import duckdb
import pyarrow as pa

from gfn_pipeline.config import Settings
from gfn_pipeline.schemas import TableSpec

_DUCKDB_TYPES = {
    pa.int32(): "INTEGER",
    pa.int64(): "BIGINT",
    pa.float64(): "DOUBLE",
    pa.string(): "VARCHAR",
    pa.bool_(): "BOOLEAN",
    pa.timestamp("us", tz="UTC"): "TIMESTAMPTZ",
}


class Warehouse(Protocol):
    def upsert(self, spec: TableSpec, data: pa.Table) -> None: ...

    def row_count(self, spec: TableSpec) -> int | None: ...


class DuckDBWarehouse:
    def __init__(self, path: Path) -> None:
        self._path = Path(path)
        self._path.parent.mkdir(parents=True, exist_ok=True)

    def upsert(self, spec: TableSpec, data: pa.Table) -> None:
        """MERGE on the primary key: re-running with the same input gives the same table."""
        with duckdb.connect(str(self._path)) as con:
            con.execute("BEGIN")
            con.execute(create_table_sql(spec))
            con.register("incoming", data.select(spec.schema.names))
            con.execute(merge_sql(spec, source="incoming"))
            con.execute("COMMIT")

    def row_count(self, spec: TableSpec) -> int | None:
        with duckdb.connect(str(self._path)) as con:
            exists = con.execute(
                "SELECT count(*) FROM information_schema.tables WHERE table_name = ?", [spec.name]
            ).fetchone()[0]
            if not exists:
                return None
            return con.execute(f"SELECT count(*) FROM {spec.name}").fetchone()[0]


def create_table_sql(spec: TableSpec) -> str:
    columns = [
        f"{f.name} {_DUCKDB_TYPES[f.type]}{'' if f.nullable else ' NOT NULL'}" for f in spec.schema
    ]
    columns.append(f"PRIMARY KEY ({', '.join(spec.primary_key)})")
    return f"CREATE TABLE IF NOT EXISTS {spec.name} (\n  " + ",\n  ".join(columns) + "\n)"


def merge_sql(spec: TableSpec, source: str) -> str:
    names = spec.schema.names
    on = " AND ".join(f"t.{k} = s.{k}" for k in spec.primary_key)
    updates = ", ".join(f"{c} = s.{c}" for c in names if c not in spec.primary_key)
    return (
        f"MERGE INTO {spec.name} t USING {source} s ON {on}\n"
        f"WHEN MATCHED THEN UPDATE SET {updates}\n"
        f"WHEN NOT MATCHED THEN INSERT ({', '.join(names)}) "
        f"VALUES ({', '.join('s.' + c for c in names)})"
    )


def get_warehouse(settings: Settings) -> Warehouse:
    if settings.env == "aws":
        raise NotImplementedError("On AWS, loading is done by Snowpipe + MERGE (sql/snowflake/).")
    return DuckDBWarehouse(settings.duckdb_path)
