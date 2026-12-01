"""Warehouse adapters.

Audited tables load in one transaction, the same three statements as in Snowflake:
  TRUNCATE staging -> COPY file into staging (+ _source_file, _loaded_at) -> MERGE into final.
"""

from __future__ import annotations

from pathlib import Path
from typing import Protocol

import duckdb
import pyarrow as pa

from gfn_pipeline.config import Settings
from gfn_pipeline.schemas import STAGING_SCHEMA, TableSpec

_DUCKDB_TYPES = {
    pa.int32(): "INTEGER",
    pa.int64(): "BIGINT",
    pa.float64(): "DOUBLE",
    pa.string(): "VARCHAR",
    pa.bool_(): "BOOLEAN",
    pa.timestamp("us", tz="UTC"): "TIMESTAMPTZ",
}


class Warehouse(Protocol):
    def load(self, spec: TableSpec, data: pa.Table, source_file: str | None = None) -> None: ...

    def row_count(self, spec: TableSpec) -> int | None: ...


class DuckDBWarehouse:
    def __init__(self, path: Path) -> None:
        self._path = Path(path)
        self._path.parent.mkdir(parents=True, exist_ok=True)

    def load(self, spec: TableSpec, data: pa.Table, source_file: str | None = None) -> None:
        """Audited tables: truncate staging, copy, MERGE on _row_hash. Others: direct MERGE."""
        with duckdb.connect(str(self._path)) as con:
            con.execute("BEGIN")
            con.execute(f"CREATE SCHEMA IF NOT EXISTS {spec.db_schema}")
            con.execute(create_table_sql(spec.qualified_name, spec.table_schema, spec.primary_key))
            con.register("incoming", data.select(spec.file_schema.names))
            if spec.audited:
                con.execute(f"CREATE SCHEMA IF NOT EXISTS {STAGING_SCHEMA}")
                con.execute(create_table_sql(spec.staging_qualified_name, spec.staging_schema))
                con.execute(f"TRUNCATE {spec.staging_qualified_name}")
                con.execute(
                    f"INSERT INTO {spec.staging_qualified_name} "
                    f"SELECT *, ? AS _source_file, CURRENT_TIMESTAMP AS _loaded_at FROM incoming",
                    [source_file],
                )
                con.execute(merge_from_staging_sql(spec))
            else:
                con.execute(merge_direct_sql(spec, source="incoming"))
            con.execute("COMMIT")

    def row_count(self, spec: TableSpec) -> int | None:
        with duckdb.connect(str(self._path)) as con:
            exists = con.execute(
                "SELECT count(*) FROM information_schema.tables "
                "WHERE table_schema = ? AND table_name = ?",
                [spec.db_schema, spec.name],
            ).fetchone()[0]
            if not exists:
                return None
            return con.execute(f"SELECT count(*) FROM {spec.qualified_name}").fetchone()[0]


def create_table_sql(
    qualified_name: str, schema: pa.Schema, primary_key: tuple[str, ...] = ()
) -> str:
    columns = [
        f"{f.name} {_DUCKDB_TYPES[f.type]}{'' if f.nullable else ' NOT NULL'}" for f in schema
    ]
    if primary_key:
        columns.append(f"PRIMARY KEY ({', '.join(primary_key)})")
    return f"CREATE TABLE IF NOT EXISTS {qualified_name} (\n  " + ",\n  ".join(columns) + "\n)"


def merge_from_staging_sql(spec: TableSpec) -> str:
    """Update only rows whose _row_hash changed; _run_id/_updated_at then point to that load."""
    on = " AND ".join(f"t.{k} = s.{k}" for k in spec.primary_key)
    updates = [f"{c} = s.{c}" for c in spec.hash_columns] + [
        "_row_hash = s._row_hash",
        "_updated_at = s._loaded_at",
        "_run_id = s._run_id",
    ]
    insert_cols = [*spec.file_schema.names, "_inserted_at", "_updated_at"]
    insert_vals = [f"s.{c}" for c in spec.file_schema.names] + ["s._loaded_at", "s._loaded_at"]
    return (
        f"MERGE INTO {spec.qualified_name} t\n"
        f"USING {spec.staging_qualified_name} s\n"
        f"  ON {on}\n"
        f"WHEN MATCHED AND t._row_hash <> s._row_hash THEN UPDATE SET\n"
        f"  {', '.join(updates)}\n"
        f"WHEN NOT MATCHED THEN INSERT ({', '.join(insert_cols)})\n"
        f"  VALUES ({', '.join(insert_vals)})"
    )


def merge_direct_sql(spec: TableSpec, source: str) -> str:
    names = spec.schema.names
    on = " AND ".join(f"t.{k} = s.{k}" for k in spec.primary_key)
    updates = ", ".join(f"{c} = s.{c}" for c in names if c not in spec.primary_key)
    return (
        f"MERGE INTO {spec.qualified_name} t USING {source} s ON {on}\n"
        f"WHEN MATCHED THEN UPDATE SET {updates}\n"
        f"WHEN NOT MATCHED THEN INSERT ({', '.join(names)}) "
        f"VALUES ({', '.join('s.' + c for c in names)})"
    )


def get_warehouse(settings: Settings) -> Warehouse:
    if settings.env == "aws":
        raise NotImplementedError("Snowflake adapter: same TRUNCATE/COPY/MERGE, see sql/snowflake/")
    return DuckDBWarehouse(settings.duckdb_path)
