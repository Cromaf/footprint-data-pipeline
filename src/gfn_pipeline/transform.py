"""Raw GFN JSON -> typed Arrow tables matching schemas.py."""

from __future__ import annotations

import logging
from typing import Any

import pyarrow as pa

from gfn_pipeline.schemas import DIM_COUNTRY

log = logging.getLogger(__name__)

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
