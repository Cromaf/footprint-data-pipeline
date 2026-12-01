"""AWS Lambda handlers: one per step, called by Step Functions. No business logic.

Event:  {"run_id": "<execution name>", "entity": "countries|types|footprint",
         "years": [2015, 2016]}            # years: optional, extract only
Return: {"run_id", "entity", "step", "status", "rows_in", "rows_out",
         "rows_inserted", "rows_updated"}  # from the step's run record
A failed step raises (its run record says FAILED) so Step Functions can Retry/Catch.
Adapters come from config: ENV=aws -> S3 + Snowflake, ENV=local -> disk + DuckDB.
"""

from __future__ import annotations

from typing import Any

from gfn_pipeline.config import Settings, configure_logging
from gfn_pipeline.pipeline import ENTITIES, run_extract, run_load, run_transform, validate_run_id
from gfn_pipeline.storage import get_storage
from gfn_pipeline.tracking import read_run_record

_RESULT_FIELDS = ("status", "rows_in", "rows_out", "rows_inserted", "rows_updated")

configure_logging()


def extract_handler(event: dict[str, Any], context: Any = None) -> dict[str, Any]:
    run_id, entity = _parse(event)
    years = event.get("years")
    if years is not None and not (
        isinstance(years, list) and all(isinstance(y, int) for y in years)
    ):
        raise ValueError(f"'years' must be a list of integers, got {years!r}")
    run_extract(run_id, entity, years)
    return _result(run_id, entity, "extract")


def transform_handler(event: dict[str, Any], context: Any = None) -> dict[str, Any]:
    run_id, entity = _parse(event)
    run_transform(run_id, entity)
    return _result(run_id, entity, "transform")


def load_handler(event: dict[str, Any], context: Any = None) -> dict[str, Any]:
    run_id, entity = _parse(event)
    run_load(run_id, entity)
    return _result(run_id, entity, "load")


def _parse(event: dict[str, Any]) -> tuple[str, str]:
    entity = event.get("entity")
    if entity not in ENTITIES:
        raise ValueError(f"unknown entity {entity!r}: expected one of {list(ENTITIES)}")
    return validate_run_id(event.get("run_id")), entity


def _result(run_id: str, entity: str, step: str) -> dict[str, Any]:
    record = read_run_record(get_storage(Settings.from_env()), run_id, entity, step) or {}
    return {"run_id": run_id, "entity": entity, "step": step} | {
        f: record.get(f) for f in _RESULT_FIELDS
    }
