"""Data quality checks. Hard failures stop the step; soft ones are logged as warnings."""

from __future__ import annotations

import logging
from dataclasses import dataclass

import pyarrow as pa
import pyarrow.compute as pc

from gfn_pipeline.schemas import DIM_COUNTRY, TableSpec

log = logging.getLogger(__name__)


class DataQualityError(Exception):
    pass


@dataclass(frozen=True)
class CheckResult:
    name: str
    passed: bool
    hard: bool
    detail: str = ""


def check_not_empty(table: pa.Table) -> CheckResult:
    return CheckResult("not_empty", table.num_rows > 0, hard=True, detail=f"rows={table.num_rows}")


def check_primary_key_unique(table: pa.Table, spec: TableSpec) -> CheckResult:
    keys = list(spec.primary_key)
    counts = table.group_by(keys).aggregate([([], "count_all")])
    duplicates = pc.sum(pc.greater(counts["count_all"], 1)).as_py() or 0
    return CheckResult(
        "primary_key_unique", duplicates == 0, hard=True, detail=f"dup_keys={duplicates}"
    )


def check_required_not_null(table: pa.Table, spec: TableSpec) -> list[CheckResult]:
    return [
        CheckResult(
            f"not_null:{col}",
            table[col].null_count == 0,
            hard=True,
            detail=f"nulls={table[col].null_count}",
        )
        for col in spec.required_columns
    ]


def check_null_rate(table: pa.Table, column: str, max_rate: float = 0.0) -> CheckResult:
    rate = table[column].null_count / table.num_rows if table.num_rows else 0.0
    return CheckResult(
        f"null_rate:{column}", rate <= max_rate, hard=False, detail=f"rate={rate:.3f}"
    )


def check_row_count_drop(previous: int | None, current: int, max_drop: float = 0.1) -> CheckResult:
    if not previous:
        return CheckResult("row_count_drop", True, hard=False, detail="no previous load")
    drop = (previous - current) / previous
    return CheckResult(
        "row_count_drop",
        drop <= max_drop,
        hard=False,
        detail=f"previous={previous} current={current}",
    )


def enforce(table_name: str, results: list[CheckResult]) -> list[CheckResult]:
    """Log every result; raise if any hard check failed. Returns the failed soft checks."""
    for r in results:
        level = logging.INFO if r.passed else (logging.ERROR if r.hard else logging.WARNING)
        log.log(
            level,
            "dq_check",
            extra={
                "table": table_name,
                "check": r.name,
                "passed": r.passed,
                "hard": r.hard,
                "detail": r.detail,
            },
        )
    failed = [r.name for r in results if r.hard and not r.passed]
    if failed:
        raise DataQualityError(f"{table_name}: hard checks failed: {failed}")
    return [r for r in results if not r.passed]


def validate_dim_country(table: pa.Table) -> list[CheckResult]:
    current = table.filter(pc.invert(pc.or_(table["is_aggregate"], table["is_historical"])))
    aggregates = pc.sum(table["is_aggregate"]).as_py() or 0
    return enforce(
        DIM_COUNTRY.name,
        [
            check_not_empty(table),
            check_primary_key_unique(table, DIM_COUNTRY),
            *check_required_not_null(table, DIM_COUNTRY),
            check_null_rate(current, "iso_a2"),
            CheckResult("has_aggregates", aggregates > 0, hard=False, detail=f"count={aggregates}"),
        ],
    )
