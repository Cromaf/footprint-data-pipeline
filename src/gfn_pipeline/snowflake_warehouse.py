"""Snowflake adapter (ENV=aws). Runs the same SQL as sql/snowflake/load_<table>.sql.

Tested against a fake connector (tests/test_snowflake_warehouse.py), not against a live
Snowflake account. Tables, stage and file format come from sql/snowflake/00_setup.sql.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pyarrow as pa

from gfn_pipeline.config import Settings
from gfn_pipeline.schemas import TableSpec
from gfn_pipeline.snowflake_sql import file_pattern, load_statements
from gfn_pipeline.warehouse import LoadResult, merge_direct_sql, read_sql


class SnowflakeWarehouse:
    def __init__(self, connect: Callable[[], Any]) -> None:
        self._connect = connect
        self._connection: Any = None

    @classmethod
    def from_settings(cls, settings: Settings) -> SnowflakeWarehouse:
        def connect() -> Any:
            import snowflake.connector  # optional extra: pip install ".[snowflake]"

            return snowflake.connector.connect(
                account=settings.snowflake_account,
                user=settings.snowflake_user,
                password=settings.snowflake_password,
                role=settings.snowflake_role,
                warehouse=settings.snowflake_warehouse,
                database=settings.snowflake_database,
            )

        return cls(connect)

    def _cursor(self) -> Any:
        if self._connection is None:
            self._connection = self._connect()
        return self._connection.cursor()

    def load(
        self,
        spec: TableSpec,
        data: pa.Table,
        run_id: str | None = None,
        source_file: str | None = None,
    ) -> LoadResult | None:
        """Audited tables: TRUNCATE -> COPY this run's file from the stage -> count -> MERGE,
        one transaction (`data` is not sent: Snowflake reads the file from S3).
        Others (ctl_pipeline_run): rows are inserted into a temp table and MERGEd."""
        cur = self._cursor()
        if not spec.audited:
            self._merge_rows(cur, spec, data)
            return None
        binds = {"run_id": run_id, "file_pattern": file_pattern(spec, run_id)}
        result: LoadResult | None = None
        try:
            for name, sql in load_statements(spec):
                cur.execute(sql, binds if "%(" in sql else None)
                if name == "count":
                    result = LoadResult(*cur.fetchone())
                elif name == "merge":
                    inserted, updated = cur.fetchone()[:2]
                    if (inserted, updated) != (result.rows_inserted, result.rows_updated):
                        raise RuntimeError(
                            f"{spec.name}: MERGE wrote {inserted}+{updated}, counts said {result}"
                        )
        except Exception:
            cur.execute("ROLLBACK")
            raise
        for view in spec.views:  # DDL commits implicitly in Snowflake: after the load
            cur.execute(read_sql(view))
        return result

    def _merge_rows(self, cur: Any, spec: TableSpec, data: pa.Table) -> None:
        if data.num_rows == 0:
            return
        temp = f"{spec.db_schema}.tmp_{spec.name}"
        cols = spec.schema.names
        cur.execute(f"CREATE OR REPLACE TEMPORARY TABLE {temp} LIKE {spec.qualified_name}")
        cur.executemany(
            f"INSERT INTO {temp} ({', '.join(cols)}) "
            f"VALUES ({', '.join(f'%({c})s' for c in cols)})",
            data.select(cols).to_pylist(),
        )
        cur.execute(merge_direct_sql(spec, source=temp))

    def row_counts(self, spec: TableSpec) -> dict[Any, int]:
        cur = self._cursor()
        if spec.partition_column:
            cur.execute(
                f"SELECT {spec.partition_column}, COUNT(*) FROM {spec.qualified_name} GROUP BY 1"
            )
            return dict(cur.fetchall())
        cur.execute(f"SELECT COUNT(*) FROM {spec.qualified_name}")
        total = cur.fetchone()[0]
        return {None: total} if total else {}

    def distinct_values(self, table: str, column: str) -> set[Any]:
        cur = self._cursor()
        cur.execute(f"SELECT DISTINCT {column} FROM core.{table}")
        return {row[0] for row in cur.fetchall()}
