"""Data quality checks. Hard failures stop the step; soft ones are logged as warnings."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc

from gfn_pipeline.config import FOOTPRINT_RECORDS, RECORD_BY_CODE, Settings
from gfn_pipeline.schemas import DIM_COUNTRY, DIM_RECORD_TYPE, FCT_FOOTPRINT, TableSpec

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


def check_row_count_drop(
    previous: dict[Any, int], current: dict[Any, int], max_drop: float = 0.1
) -> CheckResult:
    """Compare row counts per partition (e.g. per year) for the partitions being loaded."""
    if not previous:
        return CheckResult("row_count_drop", True, hard=False, detail="no previous load")
    dropped = {
        key: f"{previous[key]}->{n}"
        for key, n in current.items()
        if previous.get(key) and (previous[key] - n) / previous[key] > max_drop
    }
    return CheckResult("row_count_drop", not dropped, hard=False, detail=f"dropped={dropped}")


def check_in_range(table: pa.Table, column: str, low: float, high: float) -> CheckResult:
    values = table[column]
    bad = pc.sum(pc.or_(pc.less(values, low), pc.greater(values, high))).as_py() or 0
    return CheckResult(
        f"range:{column}", bad == 0, hard=True, detail=f"outside [{low}, {high}]: {bad}"
    )


def check_non_negative(table: pa.Table, column: str) -> CheckResult:
    bad = pc.sum(pc.less(table[column], 0)).as_py() or 0
    return CheckResult(f"non_negative:{column}", bad == 0, hard=True, detail=f"negative={bad}")


def check_references(data: pa.Table, column: str, target: str, existing: set[Any]) -> CheckResult:
    missing = sorted(set(data[column].to_pylist()) - existing)
    return CheckResult(
        f"reference:{column}->{target}",
        not missing,
        hard=True,
        detail=f"missing={missing[:20]}{' ...' if len(missing) > 20 else ''}",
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
    failed = [f"{r.name} ({r.detail})" for r in results if r.hard and not r.passed]
    if failed:
        raise DataQualityError(f"{table_name}: hard checks failed: {'; '.join(failed)}")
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


def check_unique(table: pa.Table, column: str, hard: bool = False) -> CheckResult:
    counts = table.group_by(column).aggregate([([], "count_all")])
    dupes = counts.filter(pc.greater(counts["count_all"], 1))[column].to_pylist()
    return CheckResult(f"unique:{column}", not dupes, hard=hard, detail=f"duplicates={dupes}")


def check_expected_records(table: pa.Table) -> list[CheckResult]:
    """The code -> record mapping the pipeline relies on (config.RECORD_BY_CODE) must hold."""
    found = dict(zip(table["code"].to_pylist(), table["record"].to_pylist(), strict=True))
    return [
        CheckResult(
            f"expected_record:{code}",
            found.get(code) == record,
            hard=True,
            detail=f"expected={record} found={found.get(code)}",
        )
        for code, record in RECORD_BY_CODE.items()
    ]


def validate_dim_record_type(table: pa.Table) -> list[CheckResult]:
    return enforce(
        DIM_RECORD_TYPE.name,
        [
            check_not_empty(table),
            check_primary_key_unique(table, DIM_RECORD_TYPE),
            *check_required_not_null(table, DIM_RECORD_TYPE),
            *check_expected_records(table),
            check_unique(table, "record"),
        ],
    )


def validate_fct_footprint(table: pa.Table) -> list[CheckResult]:
    records = set(table["record"].to_pylist())
    footprint = table.filter(pc.is_in(table["record"], pa.array(sorted(FOOTPRINT_RECORDS))))
    return enforce(
        FCT_FOOTPRINT.name,
        [
            check_not_empty(table),
            check_primary_key_unique(table, FCT_FOOTPRINT),
            *check_required_not_null(table, FCT_FOOTPRINT),
            check_in_range(table, "year", Settings.from_env().start_year, date.today().year),
            check_non_negative(table, "value"),
            check_non_negative(table, "carbon"),
            *[
                CheckResult(
                    f"expected_record:{r}",
                    r in records,
                    hard=True,
                    detail=f"found={sorted(records)}",
                )
                for r in RECORD_BY_CODE.values()
            ],
            check_null_rate(table, "value"),
            check_null_rate(footprint, "carbon", max_rate=0.5),
        ],
    )
