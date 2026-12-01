"""Run records for ctl_pipeline_run.

Each step writes its record as JSON to storage (RUNNING at start, SUCCESS/FAILED at end).
The records are loaded into the warehouse like any other data, so no step needs a
warehouse connection just to report its status.
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa

from gfn_pipeline.quality import CheckResult
from gfn_pipeline.schemas import CTL_PIPELINE_RUN
from gfn_pipeline.storage import Storage

log = logging.getLogger(__name__)

RUNS_PREFIX = "runs"
_MAX_ERROR_LENGTH = 1000


@dataclass
class RunRecord:
    run_id: str
    step: str
    entity: str
    status: str = "RUNNING"
    started_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    finished_at: datetime | None = None
    rows_in: int | None = None
    rows_out: int | None = None
    source_path: str | None = None
    target_path: str | None = None
    dq_warnings: list[CheckResult] = field(default_factory=list)
    error_message: str | None = None
    params: dict[str, Any] = field(default_factory=dict)
    rows_inserted: int | None = None
    rows_updated: int | None = None

    @property
    def key(self) -> str:
        return f"{RUNS_PREFIX}/run_id={self.run_id}/{self.entity}_{self.step}.json"

    def to_json(self) -> bytes:
        row = asdict(self)
        row["started_at"] = self.started_at.isoformat()
        row["finished_at"] = self.finished_at.isoformat() if self.finished_at else None
        row["params"] = json.dumps(self.params) if self.params else None
        row["dq_warnings"] = (
            json.dumps([{"check": w.name, "detail": w.detail} for w in self.dq_warnings])
            if self.dq_warnings
            else None
        )
        return json.dumps(row).encode("utf-8")


@contextmanager
def track_step(
    storage: Storage, run_id: str, step: str, entity: str, source_path: str | None = None
) -> Iterator[RunRecord]:
    """Write the run record around a step. The step fills rows, paths and warnings."""
    record = RunRecord(run_id=run_id, step=step, entity=entity, source_path=source_path)
    storage.write_bytes(record.key, record.to_json())
    started = time.monotonic()
    log.info("step_started", extra={"run_id": run_id, "step": step, "entity": entity})
    try:
        yield record
    except Exception as exc:
        record.status = "FAILED"
        record.error_message = f"{type(exc).__name__}: {exc}"[:_MAX_ERROR_LENGTH]
        raise
    else:
        record.status = "SUCCESS"
    finally:
        record.finished_at = datetime.now(UTC)
        storage.write_bytes(record.key, record.to_json())
        log.log(
            logging.INFO if record.status == "SUCCESS" else logging.ERROR,
            "step_finished",
            extra={
                "run_id": run_id,
                "step": step,
                "entity": entity,
                "status": record.status,
                "rows_in": record.rows_in,
                "rows_out": record.rows_out,
                "ms": round((time.monotonic() - started) * 1000),
                "error": record.error_message,
            },
        )


def read_run_records(storage: Storage, run_id: str | None = None) -> pa.Table:
    """Run records (of one run, or all runs) as a ctl_pipeline_run table."""
    prefix = f"{RUNS_PREFIX}/run_id={run_id}/" if run_id else f"{RUNS_PREFIX}/"
    rows = []
    for key in storage.list_keys(prefix):
        row = json.loads(storage.read_bytes(key))
        row["started_at"] = datetime.fromisoformat(row["started_at"])
        if row["finished_at"]:
            row["finished_at"] = datetime.fromisoformat(row["finished_at"])
        rows.append(row)
    return pa.Table.from_pylist(rows, schema=CTL_PIPELINE_RUN.schema)


class MissingInputError(RuntimeError):
    """The step this one depends on has not run successfully for this run_id."""


def read_run_record(storage: Storage, run_id: str, entity: str, step: str) -> dict | None:
    """The run record of one step as stored (None if the step never ran)."""
    key = RunRecord(run_id=run_id, step=step, entity=entity).key
    try:
        return json.loads(storage.read_bytes(key))
    except FileNotFoundError:
        return None


def output_of(storage: Storage, run_id: str, entity: str, step: str) -> str:
    """target_path of a successful earlier step. This is how steps find their input."""
    record = read_run_record(storage, run_id, entity, step)
    if not record or record.get("status") != "SUCCESS" or not record.get("target_path"):
        status = record.get("status") if record else "not found"
        raise MissingInputError(
            f"No successful {step} for run_id={run_id}, entity={entity} ({status}). "
            f"Run `{entity} {step} --run-id {run_id}` first."
        )
    return record["target_path"]
