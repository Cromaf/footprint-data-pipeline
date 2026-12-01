"""Pipeline steps. Each step is one entry point (one Lambda on AWS) and only
exchanges storage keys with the next step.

Usage: python -m gfn_pipeline.pipeline countries [--date YYYY-MM-DD]
"""

from __future__ import annotations

import argparse
import json
import logging
import re
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date

from gfn_pipeline.config import Settings, configure_logging
from gfn_pipeline.extract import GFNClient
from gfn_pipeline.quality import check_row_count_drop, enforce, validate_dim_country
from gfn_pipeline.schemas import DIM_COUNTRY, TABLES
from gfn_pipeline.storage import Storage, get_storage, parquet_to_table, table_to_parquet
from gfn_pipeline.transform import transform_countries
from gfn_pipeline.warehouse import Warehouse, get_warehouse

log = logging.getLogger("gfn_pipeline.pipeline")

_PARTITION = re.compile(r"ingestion_date=\d{4}-\d{2}-\d{2}")


def run_extract_countries(
    ingestion_date: date | None = None,
    *,
    settings: Settings | None = None,
    storage: Storage | None = None,
    client: GFNClient | None = None,
) -> str:
    """API /countries -> raw JSON. Returns the raw key."""
    settings = settings or Settings.from_env()
    storage = storage or get_storage(settings)
    client = client or GFNClient(settings)
    partition = f"ingestion_date={(ingestion_date or date.today()).isoformat()}"
    with _step("extract", dataset="countries"):
        payload = client.get_countries()
        key = f"raw/gfn/countries/{partition}/countries.json"
        storage.write_bytes(key, json.dumps(payload, ensure_ascii=False).encode("utf-8"))
        log.info("raw_written", extra={"key": key, "rows": len(payload)})
    return key


def run_transform_countries(raw_key: str, *, storage: Storage | None = None) -> str:
    """Raw JSON -> validated dim_country Parquet. Returns the processed key."""
    storage = storage or get_storage(Settings.from_env())
    with _step("transform", dataset="countries"):
        raw = json.loads(storage.read_bytes(raw_key))
        table = transform_countries(raw)
        validate_dim_country(table)
        name = DIM_COUNTRY.name
        key = f"processed/gfn/{name}/{_partition_of(raw_key)}/{name}.parquet"
        storage.write_bytes(key, table_to_parquet(table))
        log.info("processed_written", extra={"key": key, "rows": table.num_rows})
    return key


def run_load(
    table_name: str,
    processed_key: str,
    *,
    storage: Storage | None = None,
    warehouse: Warehouse | None = None,
) -> int:
    """Processed Parquet -> warehouse MERGE. Returns the table's row count after the load."""
    settings = Settings.from_env()
    storage = storage or get_storage(settings)
    warehouse = warehouse or get_warehouse(settings)
    spec = TABLES[table_name]
    with _step("load", dataset=table_name):
        data = parquet_to_table(storage.read_bytes(processed_key))
        previous = warehouse.row_count(spec)
        enforce(spec.name, [check_row_count_drop(previous, data.num_rows)])
        warehouse.upsert(spec, data)
        total = warehouse.row_count(spec)
        log.info(
            "loaded",
            extra={
                "table": spec.name,
                "rows_in": data.num_rows,
                "rows_before": previous,
                "rows_after": total,
            },
        )
    return total


def run_countries(ingestion_date: date | None = None) -> int:
    raw_key = run_extract_countries(ingestion_date)
    processed_key = run_transform_countries(raw_key)
    return run_load(DIM_COUNTRY.name, processed_key)


@contextmanager
def _step(step: str, **fields: str) -> Iterator[None]:
    started = time.monotonic()
    log.info("step_started", extra={"step": step, **fields})
    try:
        yield
    except Exception:
        log.exception("step_failed", extra={"step": step, **fields})
        raise
    log.info(
        "step_finished",
        extra={"step": step, **fields, "ms": round((time.monotonic() - started) * 1000)},
    )


def _partition_of(key: str) -> str:
    match = _PARTITION.search(key)
    if not match:
        raise ValueError(f"No ingestion_date partition in key: {key}")
    return match.group(0)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Run the GFN pipeline locally.")
    parser.add_argument("dataset", choices=["countries"])
    parser.add_argument("--date", type=date.fromisoformat, help="ingestion date (default: today)")
    args = parser.parse_args(argv)
    configure_logging()
    run_countries(args.date)


if __name__ == "__main__":
    main()
