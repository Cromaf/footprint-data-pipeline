"""Table contracts shared by transform, quality checks and warehouse DDL."""

from __future__ import annotations

from dataclasses import dataclass

import pyarrow as pa


@dataclass(frozen=True)
class TableSpec:
    name: str
    schema: pa.Schema
    primary_key: tuple[str, ...]

    @property
    def required_columns(self) -> list[str]:
        return [f.name for f in self.schema if not f.nullable]


DIM_COUNTRY = TableSpec(
    name="dim_country",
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

TABLES: dict[str, TableSpec] = {spec.name: spec for spec in (DIM_COUNTRY,)}
