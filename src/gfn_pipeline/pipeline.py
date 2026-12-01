"""Pipeline steps. Each step is one entry point (one Lambda on AWS) and only
exchanges storage keys and the run_id with the next step.

Usage: python -m gfn_pipeline.pipeline countries [--date YYYY-MM-DD]
"""

from __future__ import annotations

import argparse
import json
import logging
import re
import uuid
from datetime import date

from gfn_pipeline.config import Settings, configure_logging
from gfn_pipeline.extract import GFNClient
from gfn_pipeline.quality import check_row_count_drop, enforce, validate_dim_country
from gfn_pipeline.schemas import CTL_PIPELINE_RUN, DIM_COUNTRY, TableSpec
from gfn_pipeline.storage import Storage, get_storage, parquet_to_table, table_to_parquet
from gfn_pipeline.tracking import read_run_records, track_step
from gfn_pipeline.transform import transform_countries
from gfn_pipeline.warehouse import Warehouse, get_warehouse

log = logging.getLogger("gfn_pipeline.pipeline")

_PARTITION = re.compile(r"ingestion_date=\d{4}-\d{2}-\d{2}")
_TABLE_BY_ENTITY: dict[str, TableSpec] = {"countries": DIM_COUNTRY}


def run_extract_countries(
    run_id: str,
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
    key = f"raw/gfn/countries/{partition}/countries.json"
    with track_step(storage, run_id, "extract", "countries", source_path="/countries") as run:
        payload = client.get_countries()
        storage.write_bytes(key, json.dumps(payload, ensure_ascii=False).encode("utf-8"))
        run.rows_out = len(payload)
        run.target_path = key
    return key


def run_transform_countries(run_id: str, raw_key: str, *, storage: Storage | None = None) -> str:
    """Raw JSON -> validated dim_country Parquet. Returns the processed key."""
    storage = storage or get_storage(Settings.from_env())
    name = DIM_COUNTRY.name
    key = f"processed/gfn/{name}/{_partition_of(raw_key)}/{name}.parquet"
    with track_step(storage, run_id, "transform", "countries", source_path=raw_key) as run:
        raw = json.loads(storage.read_bytes(raw_key))
        run.rows_in = len(raw)
        table = transform_countries(raw)
        run.dq_warnings = validate_dim_country(table)
        storage.write_bytes(key, table_to_parquet(table))
        run.rows_out = table.num_rows
        run.target_path = key
    return key


def run_load(
    run_id: str,
    entity: str,
    processed_key: str,
    *,
    storage: Storage | None = None,
    warehouse: Warehouse | None = None,
) -> int:
    """Processed Parquet -> warehouse MERGE. Returns the table's row count after the load."""
    settings = Settings.from_env()
    storage = storage or get_storage(settings)
    warehouse = warehouse or get_warehouse(settings)
    spec = _TABLE_BY_ENTITY[entity]
    with track_step(storage, run_id, "load", entity, source_path=processed_key) as run:
        data = parquet_to_table(storage.read_bytes(processed_key))
        run.rows_in = data.num_rows
        previous = warehouse.row_count(spec)
        run.dq_warnings = enforce(spec.name, [check_row_count_drop(previous, data.num_rows)])
        warehouse.upsert(spec, data)
        run.rows_out = warehouse.row_count(spec)
        run.target_path = spec.name
    return run.rows_out


def load_run_records(
    run_id: str | None = None,
    *,
    storage: Storage | None = None,
    warehouse: Warehouse | None = None,
) -> int:
    """Merge run records into ctl_pipeline_run (all runs by default, so records that
    could not be loaded earlier catch up). On AWS, Snowpipe does this."""
    settings = Settings.from_env()
    storage = storage or get_storage(settings)
    warehouse = warehouse or get_warehouse(settings)
    records = read_run_records(storage, run_id)
    warehouse.upsert(CTL_PIPELINE_RUN, records)
    log.info("run_records_loaded", extra={"run_id": run_id, "rows": records.num_rows})
    return records.num_rows


def run_countries(ingestion_date: date | None = None, run_id: str | None = None) -> str:
    """Extract -> transform -> load for countries. Run records are loaded even on failure."""
    run_id = run_id or str(uuid.uuid4())
    try:
        raw_key = run_extract_countries(run_id, ingestion_date)
        processed_key = run_transform_countries(run_id, raw_key)
        run_load(run_id, "countries", processed_key)
    finally:
        try:
            load_run_records()
        except Exception:
            # Don't hide the step's own error; the records stay in storage for the next run.
            log.exception("run_records_not_loaded", extra={"run_id": run_id})
    return run_id


def _partition_of(key: str) -> str:
    match = _PARTITION.search(key)
    if not match:
        raise ValueError(f"No ingestion_date partition in key: {key}")
    return match.group(0)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Run the GFN pipeline locally.")
    parser.add_argument("entity", choices=["countries"])
    parser.add_argument("--date", type=date.fromisoformat, help="ingestion date (default: today)")
    args = parser.parse_args(argv)
    configure_logging()
    run_countries(args.date)


if __name__ == "__main__":
    main()
