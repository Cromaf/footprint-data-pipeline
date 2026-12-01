"""Raw GFN JSON -> typed Arrow tables matching schemas.py."""

from __future__ import annotations

import hashlib
import logging
from typing import Any

import pyarrow as pa

from gfn_pipeline.schemas import DIM_COUNTRY, TableSpec

log = logging.getLogger(__name__)

_NULL = "∅"


def row_hash(row: dict[str, Any], columns: list[str]) -> str:
    """MD5 of the given columns. Floats are fixed to 10 decimals so the hash is stable."""
    parts = []
    for c in columns:
        v = row.get(c)
        if v is None:
            parts.append(_NULL)
        elif isinstance(v, float):
            parts.append(f"{v:.10f}")
        else:
            parts.append(str(v))
    return hashlib.md5("|".join(parts).encode("utf-8")).hexdigest()


def add_audit_columns(table: pa.Table, spec: TableSpec, run_id: str) -> pa.Table:
    """Append _run_id and _row_hash (over the non-key columns) for the processed file."""
    columns = spec.hash_columns
    hashes = [row_hash(row, columns) for row in table.select(columns).to_pylist()]
    table = table.append_column("_run_id", pa.array([run_id] * table.num_rows, pa.string()))
    table = table.append_column("_row_hash", pa.array(hashes, pa.string()))
    return table.cast(spec.file_schema)


AGGREGATE_MIN_CODE = 1000
# Ethiopia PDR, Sudan (former), Yugoslav SFR: no longer exist, kept for history.
HISTORICAL_COUNTRY_CODES = frozenset({62, 206, 248})


def transform_countries(raw: list[dict[str, Any]]) -> pa.Table:
    """Build dim_country. Entries without a numeric code (the `all` pseudo-entry) are dropped."""
    rows = []
    for item in raw:
        code = _to_int(item.get("countryCode"))
        if code is None:
            continue
        rows.append(
            {
                "country_code": code,
                "country_name": _clean_str(item.get("countryName")),
                "short_name": _clean_str(item.get("shortName")),
                "iso_a2": _clean_str(item.get("isoa2")),
                "score": _clean_str(item.get("score")),
                "is_aggregate": code >= AGGREGATE_MIN_CODE,
                "is_historical": code in HISTORICAL_COUNTRY_CODES,
            }
        )
    rows.sort(key=lambda r: r["country_code"])
    log.info(
        "transform_countries",
        extra={"rows_in": len(raw), "rows_out": len(rows), "rows_dropped": len(raw) - len(rows)},
    )
    return pa.Table.from_pylist(rows, schema=DIM_COUNTRY.schema)


def _to_int(value: Any) -> int | None:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _clean_str(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None
