"""Table contracts shared by transform, quality checks and warehouse DDL.

Audited tables (dims/facts) go through a staging table that is truncated on every load:
  processed file : business columns + _run_id, _row_hash        (written by transform)
  staging table  : file columns     + _source_file, _loaded_at  (added by the load/COPY)
  final table    : file columns     + _inserted_at, _updated_at (set by the MERGE)
"""

from __future__ import annotations

from dataclasses import dataclass

import pyarrow as pa

_TIMESTAMP = pa.timestamp("us", tz="UTC")

FILE_AUDIT_COLUMNS = [
    pa.field("_run_id", pa.string(), nullable=False),
    pa.field("_row_hash", pa.string(), nullable=False),
]
STAGING_AUDIT_COLUMNS = [
    pa.field("_source_file", pa.string(), nullable=False),
    pa.field("_loaded_at", _TIMESTAMP, nullable=False),
]
FINAL_AUDIT_COLUMNS = [
    pa.field("_inserted_at", _TIMESTAMP, nullable=False),
    pa.field("_updated_at", _TIMESTAMP, nullable=False),
]

STAGING_SCHEMA = "staging"


@dataclass(frozen=True)
class Reference:
    """Foreign key checked at load time: every value of `column` must exist in the target."""

    column: str
    table: str
    target_column: str


@dataclass(frozen=True)
class TableSpec:
    name: str
    schema: pa.Schema  # business columns
    primary_key: tuple[str, ...]
    db_schema: str = "core"
    staging_name: str | None = None  # None: loaded with a direct MERGE, no audit columns
    references: tuple[Reference, ...] = ()
    partition_column: str | None = None  # row-count drop check is done per value of it
    views: tuple[str, ...] = ()  # sql/<name>.sql, (re)created after each load of this table

    @property
    def audited(self) -> bool:
        return self.staging_name is not None

    @property
    def qualified_name(self) -> str:
        return f"{self.db_schema}.{self.name}"

    @property
    def staging_qualified_name(self) -> str:
        return f"{STAGING_SCHEMA}.{self.staging_name}"

    @property
    def required_columns(self) -> list[str]:
        return [f.name for f in self.schema if not f.nullable]

    @property
    def hash_columns(self) -> list[str]:
        """Non-key business columns: a change in any of them changes _row_hash."""
        return [c for c in self.schema.names if c not in self.primary_key]

    @property
    def file_schema(self) -> pa.Schema:
        return _extend(self.schema, FILE_AUDIT_COLUMNS) if self.audited else self.schema

    @property
    def staging_schema(self) -> pa.Schema:
        return _extend(self.file_schema, STAGING_AUDIT_COLUMNS)

    @property
    def table_schema(self) -> pa.Schema:
        return _extend(self.file_schema, FINAL_AUDIT_COLUMNS) if self.audited else self.schema


def _extend(schema: pa.Schema, fields: list[pa.Field]) -> pa.Schema:
    for f in fields:
        schema = schema.append(f)
    return schema


DIM_COUNTRY = TableSpec(
    name="dim_country",
    staging_name="stg_country",
    schema=pa.schema(
        [
            pa.field("country_code", pa.int32(), nullable=False),
            pa.field("country_name", pa.string(), nullable=False),
            pa.field("short_name", pa.string()),
            pa.field("iso_a2", pa.string()),
            pa.field("score", pa.string()),
            pa.field("is_aggregate", pa.bool_(), nullable=False),
            pa.field("is_historical", pa.bool_(), nullable=False),
        ]
    ),
    primary_key=("country_code",),
)

DIM_RECORD_TYPE = TableSpec(
    name="dim_record_type",
    staging_name="stg_record_type",
    schema=pa.schema(
        [
            pa.field("code", pa.string(), nullable=False),
            pa.field("record", pa.string(), nullable=False),
            pa.field("name", pa.string(), nullable=False),
            pa.field("note", pa.string()),
        ]
    ),
    primary_key=("code",),
)

FCT_FOOTPRINT = TableSpec(
    name="fct_footprint",
    staging_name="stg_footprint",
    schema=pa.schema(
        [
            pa.field("country_code", pa.int32(), nullable=False),
            pa.field("year", pa.int32(), nullable=False),
            pa.field("record", pa.string(), nullable=False),
            pa.field("value", pa.float64()),
            pa.field("carbon", pa.float64()),
            pa.field("crop_land", pa.float64()),
            pa.field("grazing_land", pa.float64()),
            pa.field("forest_land", pa.float64()),
            pa.field("fishing_ground", pa.float64()),
            pa.field("builtup_land", pa.float64()),
            pa.field("has_breakdown", pa.bool_()),  # NULL for records without breakdown
            pa.field("score", pa.string()),
        ]
    ),
    primary_key=("country_code", "year", "record"),
    references=(
        Reference("country_code", "dim_country", "country_code"),
        Reference("record", "dim_record_type", "record"),
    ),
    partition_column="year",
    views=("vw_carbon_by_country_year",),
)

CTL_PIPELINE_RUN = TableSpec(
    name="ctl_pipeline_run",
    db_schema="ops",
    schema=pa.schema(
        [
            pa.field("run_id", pa.string(), nullable=False),
            pa.field("step", pa.string(), nullable=False),
            pa.field("entity", pa.string(), nullable=False),
            pa.field("status", pa.string(), nullable=False),
            pa.field("started_at", _TIMESTAMP, nullable=False),
            pa.field("finished_at", _TIMESTAMP),
            pa.field("rows_in", pa.int32()),
            pa.field("rows_out", pa.int32()),
            pa.field("source_path", pa.string()),
            pa.field("target_path", pa.string()),
            pa.field("dq_warnings", pa.string()),
            pa.field("error_message", pa.string()),
            pa.field("params", pa.string()),  # JSON: what the step was asked, e.g. years
            pa.field("rows_inserted", pa.int32()),  # load only
            pa.field("rows_updated", pa.int32()),  # load only: key existed, hash differed
        ]
    ),
    primary_key=("run_id", "step", "entity"),
)

TABLES: dict[str, TableSpec] = {
    spec.name: spec for spec in (DIM_COUNTRY, DIM_RECORD_TYPE, FCT_FOOTPRINT, CTL_PIPELINE_RUN)
}
