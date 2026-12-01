"""sql/snowflake/ must match what the generator renders from the table specs."""

from __future__ import annotations

from pathlib import Path

import pytest

from gfn_pipeline.schemas import TABLES
from gfn_pipeline.snowflake_sql import render_load_sql, render_setup_sql

SNOWFLAKE_DIR = Path(__file__).resolve().parents[1] / "sql" / "snowflake"
AUDITED = [name for name, spec in TABLES.items() if spec.audited]
HINT = "is out of date: run `python scripts/render_snowflake_sql.py`"


def committed(name: str) -> str:
    return (SNOWFLAKE_DIR / name).read_text(encoding="utf-8").replace("\r\n", "\n")


@pytest.mark.parametrize("table", AUDITED)
def test_snowflake_load_sql_is_up_to_date(table: str) -> None:
    name = f"load_{table}.sql"
    assert committed(name) == render_load_sql(TABLES[table]), f"{name} {HINT}"


def test_snowflake_setup_sql_is_up_to_date() -> None:
    assert committed("00_setup.sql") == render_setup_sql(), f"00_setup.sql {HINT}"
