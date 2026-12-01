"""Write sql/snowflake/00_setup.sql and load_<table>.sql for every audited table.

Usage: python scripts/render_snowflake_sql.py
tests/test_snowflake_sql.py fails if the committed files are out of date.
"""

from __future__ import annotations

from pathlib import Path

from gfn_pipeline.schemas import TABLES
from gfn_pipeline.snowflake_sql import render_load_sql, render_setup_sql

OUT = Path(__file__).resolve().parents[1] / "sql" / "snowflake"


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    setup = OUT / "00_setup.sql"
    setup.write_text(render_setup_sql(), encoding="utf-8", newline="\n")
    print(f"wrote {setup.relative_to(OUT.parents[1])}")
    for spec in TABLES.values():
        if spec.audited:
            path = OUT / f"load_{spec.name}.sql"
            path.write_text(render_load_sql(spec), encoding="utf-8", newline="\n")
            print(f"wrote {path.relative_to(OUT.parents[1])}")


if __name__ == "__main__":
    main()
