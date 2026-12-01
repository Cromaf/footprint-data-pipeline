"""Pipeline steps. Each step runs on its own (one Lambda on AWS):

  extract   : API -> raw/ (JSON exactly as received)
  transform : raw/ -> processed/ (Parquet, explicit schema, _run_id + _row_hash)
  load      : processed/ -> staging (truncate + copy) -> MERGE into core, one step

Each step takes (run_id, entity), finds its input through the previous step's run
record, writes its output to storage and its own row to ops.ctl_pipeline_run.
Re-running a step with the same run_id overwrites its own output (idempotent).
"""

from __future__ import annotations

import fnmatch
import functools
import json
import logging
import re
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date
from typing import Any

import pyarrow as pa

from gfn_pipeline.config import Settings
from gfn_pipeline.extract import GFNClient
from gfn_pipeline.quality import (
    CheckResult,
    check_references,
    check_row_count_drop,
    enforce,
    validate_dim_country,
    validate_dim_record_type,
    validate_fct_footprint,
)
from gfn_pipeline.schemas import (
    CTL_PIPELINE_RUN,
    DIM_COUNTRY,
    DIM_RECORD_TYPE,
    FCT_FOOTPRINT,
    TableSpec,
)
from gfn_pipeline.storage import Storage, get_storage, parquet_to_table, table_to_parquet
from gfn_pipeline.tracking import output_of, read_run_records, track_step
from gfn_pipeline.transform import (
    add_audit_columns,
    transform_countries,
    transform_footprint,
    transform_record_types,
)
from gfn_pipeline.warehouse import Warehouse, get_warehouse

log = logging.getLogger("gfn_pipeline.pipeline")

STEPS = ("extract", "transform", "load")
_PARTITION = re.compile(r"ingestion_date=\d{4}-\d{2}-\d{2}")

# (file name in raw/, API path) for one extract
Request = tuple[str, str]


@dataclass
class ExtractPlan:
    """What an extract will request, plus responses already fetched while planning."""

    requests: list[Request]
    prefetched: dict[str, Any] = field(default_factory=dict)  # raw file name -> payload
    params: dict[str, Any] = field(default_factory=dict)  # recorded in ctl_pipeline_run


PlanFn = Callable[[GFNClient, Settings, list[int] | None], ExtractPlan]


@dataclass(frozen=True)
class Entity:
    """Everything the generic steps need to know about one dataset."""

    name: str
    spec: TableSpec
    plan: PlanFn
    transform: Callable[[list[dict[str, Any]]], pa.Table]
    validate: Callable[[pa.Table], list[CheckResult]]
    yearly: bool = False
    data_files: str = "*.json"  # raw files the transform reads (others are context only)


class YearsNotAvailableError(ValueError):
    pass


def resolve_years(
    years_response: list[dict[str, Any]], requested: list[int] | None, start_year: int
) -> list[int]:
    """Year window for the footprint extract, from the /years response.

    Default: max(start_year, min year) .. max year. Requested years must all exist in
    /years and not be before start_year.
    """
    available = sorted({int(y["year"]) for y in years_response})
    if not available:
        raise YearsNotAvailableError("GFN /years returned no years.")
    if requested is None:
        low, high = max(start_year, available[0]), available[-1]
        return [y for y in available if low <= y <= high]
    missing = sorted(set(requested) - set(available))
    if missing:
        raise YearsNotAvailableError(
            f"Requested years not available from GFN: {', '.join(map(str, missing))}. "
            f"Available: {available[0]}-{available[-1]}."
        )
    too_early = sorted(y for y in set(requested) if y < start_year)
    if too_early:
        raise YearsNotAvailableError(
            f"Requested years before the pipeline start year {start_year}: "
            f"{', '.join(map(str, too_early))}."
        )
    return sorted(set(requested))


def _single(endpoint: str) -> PlanFn:
    return lambda client, settings, years: ExtractPlan([(f"{endpoint}.json", endpoint)])


def _footprint_plan(client: GFNClient, settings: Settings, years: list[int] | None) -> ExtractPlan:
    """Call /years once, keep its response, then one /data request per resolved year."""
    years_response = client.get_years()
    resolved = resolve_years(years_response, years, settings.start_year)
    codes = ",".join(settings.record_codes)
    return ExtractPlan(
        requests=[(f"year={y}.json", f"data/all/{y}/{codes}") for y in resolved],
        prefetched={"years.json": years_response},
        params={"years": resolved, "codes": list(settings.record_codes)},
    )


# Order matters: dims are loaded before the fact that references them.
ENTITIES: dict[str, Entity] = {
    e.name: e
    for e in (
        Entity(
            "countries",
            DIM_COUNTRY,
            _single("countries"),
            transform_countries,
            validate_dim_country,
        ),
        Entity(
            "types",
            DIM_RECORD_TYPE,
            _single("types"),
            transform_record_types,
            validate_dim_record_type,
        ),
        Entity(
            "footprint",
            FCT_FOOTPRINT,
            _footprint_plan,
            transform_footprint,
            validate_fct_footprint,
            yearly=True,
            data_files="year=*.json",
        ),
    )
}


_RUN_ID = re.compile(r"[A-Za-z0-9_-]{1,80}")


def new_run_id() -> str:
    return str(uuid.uuid4())


def validate_run_id(run_id: str) -> str:
    """Letters, digits, '-' and '_' only (like a Step Functions execution name):
    the run_id becomes part of storage paths."""
    if not isinstance(run_id, str) or not _RUN_ID.fullmatch(run_id):
        raise ValueError(f"invalid run id {run_id!r}: use letters, digits, - or _")
    return run_id


def _syncs_run_records(step: Callable[..., Any]) -> Callable[..., Any]:
    """After every step (success or failure), copy run records into ops.ctl_pipeline_run."""

    @functools.wraps(step)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        try:
            return step(*args, **kwargs)
        finally:
            sync_run_records()

    return wrapper


@_syncs_run_records
def run_extract(
    run_id: str,
    entity: str,
    years: list[int] | None = None,
    *,
    ingestion_date: date | None = None,
    storage: Storage | None = None,
    client: GFNClient | None = None,
) -> str:
    """API -> raw JSON, one file per request. Returns the run's raw folder."""
    ent = ENTITIES[entity]
    if years and not ent.yearly:
        raise ValueError(f"--years is only valid for yearly entities, not {entity}")
    settings = Settings.from_env()
    storage = storage or get_storage(settings)
    partition = f"ingestion_date={(ingestion_date or date.today()).isoformat()}"
    folder = f"raw/gfn/{entity}/{partition}/run_id={run_id}/"
    with track_step(storage, run_id, "extract", entity) as run:
        client = client or GFNClient(settings)
        plan = ent.plan(client, settings, years)
        run.params = plan.params
        run.source_path = ", ".join(f"/{path}" for _, path in plan.requests)
        storage.delete_prefix(folder)  # same run_id re-run: replace, never mix
        for file_name, payload in plan.prefetched.items():
            storage.write_bytes(folder + file_name, json.dumps(payload).encode("utf-8"))
        rows, warnings = 0, []
        for file_name, path in plan.requests:
            payload = client.get(path)
            storage.write_bytes(folder + file_name, json.dumps(payload).encode("utf-8"))
            rows += len(payload)
            if not payload:
                warnings.append(CheckResult(f"empty_response:{file_name}", False, hard=False))
        run.rows_out = rows
        run.dq_warnings = warnings
        run.target_path = folder
    return folder


@_syncs_run_records
def run_transform(run_id: str, entity: str, *, storage: Storage | None = None) -> str:
    """Raw JSON of this run -> validated Parquet. Returns the processed key."""
    ent = ENTITIES[entity]
    storage = storage or get_storage(Settings.from_env())
    table_name = ent.spec.name
    with track_step(storage, run_id, "transform", entity) as run:
        raw_folder = output_of(storage, run_id, entity, "extract")
        run.source_path = raw_folder
        raw: list[dict[str, Any]] = []
        for key in storage.list_keys(raw_folder):
            if fnmatch.fnmatch(key.rsplit("/", 1)[-1], ent.data_files):
                raw.extend(json.loads(storage.read_bytes(key)))
        run.rows_in = len(raw)
        table = ent.transform(raw)
        run.dq_warnings = ent.validate(table)
        table = add_audit_columns(table, ent.spec, run_id)
        key = (
            f"processed/gfn/{table_name}/{_partition_of(raw_folder)}/"
            f"run_id={run_id}/{table_name}.parquet"
        )
        storage.write_bytes(key, table_to_parquet(table))
        run.rows_out = table.num_rows
        run.target_path = key
    return key


@_syncs_run_records
def run_load(
    run_id: str,
    entity: str,
    *,
    storage: Storage | None = None,
    warehouse: Warehouse | None = None,
) -> int:
    """Processed Parquet of this run -> staging -> MERGE into core.

    rows_in = this run's staging rows, rows_out = rows_inserted + rows_updated
    (rows actually written); unchanged rows = rows_in - rows_out. Returns rows_out.
    """
    spec = ENTITIES[entity].spec
    settings = Settings.from_env()
    storage = storage or get_storage(settings)
    warehouse = warehouse or get_warehouse(settings)
    with track_step(storage, run_id, "load", entity) as run:
        processed_key = output_of(storage, run_id, entity, "transform")
        run.source_path = processed_key
        data = parquet_to_table(storage.read_bytes(processed_key))
        run.dq_warnings = enforce(
            spec.name,
            [
                *(
                    check_references(
                        data,
                        ref.column,
                        ref.table,
                        warehouse.distinct_values(ref.table, ref.target_column),
                    )
                    for ref in spec.references
                ),
                check_row_count_drop(warehouse.row_counts(spec), _row_counts(data, spec)),
            ],
        )
        result = warehouse.load(spec, data, run_id=run_id, source_file=processed_key)
        run.rows_in = result.rows_in
        run.rows_inserted = result.rows_inserted
        run.rows_updated = result.rows_updated
        run.rows_out = result.rows_written
        run.target_path = spec.qualified_name
    return run.rows_out


STEP_FUNCTIONS: dict[str, Callable[..., Any]] = {
    "extract": run_extract,
    "transform": run_transform,
    "load": run_load,
}


def run_entity(entity: str, run_id: str | None = None, years: list[int] | None = None) -> str:
    """extract -> transform -> load for one entity. Only loops over steps."""
    run_id = run_id or new_run_id()
    run_extract(run_id, entity, years)
    run_transform(run_id, entity)
    run_load(run_id, entity)
    return run_id


def run_all(run_id: str | None = None, years: list[int] | None = None) -> str:
    """Every entity in load order under one run_id. Only loops over entities."""
    run_id = run_id or new_run_id()
    for name, ent in ENTITIES.items():
        run_entity(name, run_id, years if ent.yearly else None)
    return run_id


def sync_run_records() -> None:
    """Merge all run records from storage into ops.ctl_pipeline_run (DuckDB locally,
    Snowflake on AWS). Never raises: the files stay the source of truth and catch up
    on the next step."""
    settings = Settings.from_env()
    try:
        records = read_run_records(get_storage(settings))
        get_warehouse(settings).load(CTL_PIPELINE_RUN, records)
    except Exception:
        log.exception("run_records_not_synced")


def _row_counts(data: pa.Table, spec: TableSpec) -> dict[Any, int]:
    if not spec.partition_column:
        return {None: data.num_rows}
    counts = data.group_by(spec.partition_column).aggregate([([], "count_all")])
    keys, values = counts[spec.partition_column].to_pylist(), counts["count_all"].to_pylist()
    return dict(zip(keys, values, strict=True))


def _partition_of(key: str) -> str:
    match = _PARTITION.search(key)
    if not match:
        raise ValueError(f"No ingestion_date partition in key: {key}")
    return match.group(0)
