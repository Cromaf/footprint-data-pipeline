"""Warehouse adapters.

Audited tables load in one transaction, the same flow locally and in Snowflake:
  TRUNCATE staging -> COPY this run's file into staging (+ _source_file, _loaded_at)
  -> count inserted/updated -> MERGE into core.
The count query and the MERGE read the same source (this run's staging rows, latest per
key), so the counts are exactly what the MERGE writes. The SQL builders take the bind
placeholder as a parameter: '?' for DuckDB, '%(run_id)s' for the Snowflake connector
(see snowflake_sql.py and sql/snowflake/).
"""

from __future__ import annotations

from dataclasses import dataclass
from importlib import resources
from pathlib import Path
from typing import Any, Protocol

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


@dataclass(frozen=True)
class LoadResult:
    rows_in: int  # this run's staging rows (latest per key) = MERGE source
    rows_inserted: int
    rows_updated: int  # key existed and _row_hash differed

    @property
    def rows_written(self) -> int:
        return self.rows_inserted + self.rows_updated


class Warehouse(Protocol):
    def load(
        self,
        spec: TableSpec,
        data: pa.Table,
        run_id: str | None = None,
        source_file: str | None = None,
    ) -> LoadResult | None: ...

    def row_counts(self, spec: TableSpec) -> dict[Any, int]: ...

    def distinct_values(self, table: str, column: str) -> set[Any]: ...


class DuckDBWarehouse:
    def __init__(self, path: Path) -> None:
        self._path = Path(path)
        self._path.parent.mkdir(parents=True, exist_ok=True)

    def load(
        self,
        spec: TableSpec,
        data: pa.Table,
        run_id: str | None = None,
        source_file: str | None = None,
    ) -> LoadResult | None:
        """Audited tables: staging + count + MERGE in one transaction, returns the counts.
        Others (ctl_pipeline_run): direct MERGE, returns None."""
        with duckdb.connect(str(self._path)) as con:
            con.execute("BEGIN")
            con.execute(f"CREATE SCHEMA IF NOT EXISTS {spec.db_schema}")
            con.execute(create_table_sql(spec.qualified_name, spec.table_schema, spec.primary_key))
            _add_missing_columns(con, spec.db_schema, spec.name, spec.table_schema)
            con.register("incoming", data.select(spec.file_schema.names))
            result = None
            if spec.audited:
                con.execute(f"CREATE SCHEMA IF NOT EXISTS {STAGING_SCHEMA}")
                con.execute(create_table_sql(spec.staging_qualified_name, spec.staging_schema))
                con.execute(f"TRUNCATE {spec.staging_qualified_name}")
                con.execute(
                    f"INSERT INTO {spec.staging_qualified_name} "
                    f"SELECT *, ? AS _source_file, CURRENT_TIMESTAMP AS _loaded_at FROM incoming",
                    [source_file],
                )
                result = LoadResult(*con.execute(count_sql(spec), [run_id]).fetchone())
                merged = con.execute(merge_sql(spec), [run_id]).fetchone()[0]
                if merged != result.rows_written:  # rolls back: no COMMIT
                    raise RuntimeError(
                        f"{spec.name}: MERGE wrote {merged} rows, counts said {result}"
                    )
            else:
                con.execute(merge_direct_sql(spec, source="incoming"))
            for view in spec.views:
                con.execute(read_sql(view))
            con.execute("COMMIT")
            return result

    def row_counts(self, spec: TableSpec) -> dict[Any, int]:
        """Rows per partition_column value ({None: total} without one); {} if no table."""
        with duckdb.connect(str(self._path)) as con:
            if not _exists(con, spec.db_schema, spec.name):
                return {}
            key = spec.partition_column or "NULL"
            rows = con.execute(
                f"SELECT {key}, count(*) FROM {spec.qualified_name} GROUP BY ALL"
            ).fetchall()
            return dict(rows)

    def distinct_values(self, table: str, column: str) -> set[Any]:
        """Distinct values of a core table column; empty if the table does not exist."""
        with duckdb.connect(str(self._path)) as con:
            if not _exists(con, "core", table):
                return set()
            return {
                r[0] for r in con.execute(f"SELECT DISTINCT {column} FROM core.{table}").fetchall()
            }


def read_sql(name: str) -> str:
    """SQL shipped with the package in gfn_pipeline/sql/<name>.sql."""
    return resources.files("gfn_pipeline").joinpath("sql", f"{name}.sql").read_text("utf-8")


def _add_missing_columns(
    con: duckdb.DuckDBPyConnection, schema: str, table: str, expected: pa.Schema
) -> None:
    """Additive schema evolution: new nullable columns are added to an existing table."""
    existing = {
        r[0]
        for r in con.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = ? AND table_name = ?",
            [schema, table],
        ).fetchall()
    }
    for f in expected:
        if f.name not in existing:
            con.execute(f"ALTER TABLE {schema}.{table} ADD COLUMN {f.name} {_DUCKDB_TYPES[f.type]}")


def _exists(con: duckdb.DuckDBPyConnection, schema: str, table: str) -> bool:
    return bool(
        con.execute(
            "SELECT count(*) FROM information_schema.tables "
            "WHERE table_schema = ? AND table_name = ?",
            [schema, table],
        ).fetchone()[0]
    )


def create_table_sql(
    qualified_name: str,
    schema: pa.Schema,
    primary_key: tuple[str, ...] = (),
    types: dict[pa.DataType, str] = _DUCKDB_TYPES,
) -> str:
    columns = [f"{f.name} {types[f.type]}{'' if f.nullable else ' NOT NULL'}" for f in schema]
    if primary_key:
        columns.append(f"PRIMARY KEY ({', '.join(primary_key)})")
    return f"CREATE TABLE IF NOT EXISTS {qualified_name} (\n  " + ",\n  ".join(columns) + "\n)"


def merge_source_sql(spec: TableSpec, param: str = "?") -> str:
    """This run's staging rows, latest per key. QUALIFY guards against the same run being
    in staging twice; without it the MERGE would be nondeterministic."""
    pk = ", ".join(spec.primary_key)
    return (
        f"SELECT * FROM {spec.staging_qualified_name}\n"
        f"    WHERE _run_id = {param}\n"
        f"    QUALIFY ROW_NUMBER() OVER (PARTITION BY {pk} ORDER BY _loaded_at DESC) = 1"
    )


def count_sql(spec: TableSpec, param: str = "?") -> str:
    """rows_in, rows_inserted, rows_updated for the MERGE that follows (portable SQL)."""
    on = " AND ".join(f"t.{k} = s.{k}" for k in spec.primary_key)
    key = spec.primary_key[0]
    return (
        f"SELECT\n"
        f"    COUNT(*) AS rows_in,\n"
        f"    COALESCE(SUM(CASE WHEN t.{key} IS NULL THEN 1 ELSE 0 END), 0) AS rows_inserted,\n"
        f"    COALESCE(SUM(CASE WHEN t.{key} IS NOT NULL AND t._row_hash <> s._row_hash\n"
        f"                      THEN 1 ELSE 0 END), 0) AS rows_updated\n"
        f"FROM (\n"
        f"    {merge_source_sql(spec, param)}\n"
        f") s\n"
        f"LEFT JOIN {spec.qualified_name} t\n"
        f"    ON {on}"
    )


def merge_sql(spec: TableSpec, param: str = "?") -> str:
    """Update only rows whose _row_hash changed (never _inserted_at); insert new keys."""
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
        f"USING (\n"
        f"    {merge_source_sql(spec, param)}\n"
        f") s\n"
        f"    ON {on}\n"
        f"WHEN MATCHED AND t._row_hash <> s._row_hash THEN UPDATE SET\n"
        f"    {', '.join(updates)}\n"
        f"WHEN NOT MATCHED THEN INSERT ({', '.join(insert_cols)})\n"
        f"    VALUES ({', '.join(insert_vals)})"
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
        from gfn_pipeline.snowflake_warehouse import SnowflakeWarehouse

        return SnowflakeWarehouse.from_settings(settings)
    return DuckDBWarehouse(settings.duckdb_path)
