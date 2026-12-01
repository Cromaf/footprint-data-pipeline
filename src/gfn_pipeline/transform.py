"""Raw GFN JSON -> typed Arrow tables matching schemas.py."""

from __future__ import annotations

import hashlib
import logging
from typing import Any

import pyarrow as pa

from gfn_pipeline.config import FOOTPRINT_RECORDS
from gfn_pipeline.schemas import DIM_COUNTRY, DIM_RECORD_TYPE, FCT_FOOTPRINT, TableSpec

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
        extra={"rows_in": len(raw), "rows_out": len(rows), "rows_filtered": len(raw) - len(rows)},
    )
    return pa.Table.from_pylist(rows, schema=DIM_COUNTRY.schema)


def transform_record_types(raw: list[dict[str, Any]]) -> pa.Table:
    """Build dim_record_type. Kept as received apart from renaming and trimming."""
    rows = [
        {
            "code": _clean_str(item.get("code")),
            "record": _clean_str(item.get("record")),
            "name": _clean_str(item.get("name")),
            "note": _clean_str(item.get("note")),
        }
        for item in raw
    ]
    rows.sort(key=lambda r: r["code"] or "")
    log.info("transform_record_types", extra={"rows_in": len(raw), "rows_out": len(rows)})
    return pa.Table.from_pylist(rows, schema=DIM_RECORD_TYPE.schema)


# API field -> fct_footprint column, for the land-type breakdown.
_COMPONENTS = {
    "carbon": "carbon",
    "cropLand": "crop_land",
    "grazingLand": "grazing_land",
    "forestLand": "forest_land",
    "fishingGround": "fishing_ground",
    "builtupLand": "builtup_land",
}


def transform_footprint(raw: list[dict[str, Any]]) -> pa.Table:
    """Build fct_footprint from /data rows (all requested years concatenated).

    has_breakdown: True when every land-type component is present, False when any is
    missing (e.g. estimate years), NULL for records that never have one (Population).
    """
    rows = []
    for item in raw:
        code, year = _to_int(item.get("countryCode")), _to_int(item.get("year"))
        if code is None or year is None:
            continue
        record = _clean_str(item.get("record"))
        components = {col: _to_float(item.get(field)) for field, col in _COMPONENTS.items()}
        has_breakdown = (
            all(v is not None for v in components.values()) if record in FOOTPRINT_RECORDS else None
        )
        rows.append(
            {
                "country_code": code,
                "year": year,
                "record": record,
                "value": _to_float(item.get("value")),
                **components,
                "has_breakdown": has_breakdown,
                "score": _clean_str(item.get("score")),
            }
        )
    rows.sort(key=lambda r: (r["year"], r["country_code"], r["record"] or ""))
    log.info(
        "transform_footprint",
        extra={"rows_in": len(raw), "rows_out": len(rows), "rows_filtered": len(raw) - len(rows)},
    )
    return pa.Table.from_pylist(rows, schema=FCT_FOOTPRINT.schema)


def _to_float(value: Any) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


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
