"""rows_inserted / rows_updated of the load step (DuckDB, fixtures, no network)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pytest

from gfn_pipeline.pipeline import run_extract, run_load, run_transform
from gfn_pipeline.schemas import DIM_COUNTRY, FCT_FOOTPRINT, TableSpec
from gfn_pipeline.storage import LocalStorage
from gfn_pipeline.transform import add_audit_columns, transform_countries, transform_footprint
from gfn_pipeline.warehouse import DuckDBWarehouse

FIXTURES = Path(__file__).parent / "fixtures"


def fixture(name: str) -> list[dict[str, Any]]:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


# (spec, business table from a fixture, column changed in scenario 3, new value)
CASES = {
    "dim_country": (
        DIM_COUNTRY,
        lambda: transform_countries(fixture("countries.json")),
        "score",
        "XX",
    ),
    "fct_footprint": (
        FCT_FOOTPRINT,
        lambda: transform_footprint(fixture("data_2010.json")),
        "value",
        123.456,
    ),
}


def core(db: Path, spec: TableSpec, where: str = "TRUE") -> list[dict[str, Any]]:
    with duckdb.connect(str(db), read_only=True) as con:
        return (
            con.sql(f"SELECT * FROM {spec.qualified_name} WHERE {where}")
            .to_arrow_table()
            .to_pylist()
        )


def key_filter(spec: TableSpec, row: dict[str, Any]) -> str:
    return " AND ".join(
        f"{k} = '{row[k]}'" if isinstance(row[k], str) else f"{k} = {row[k]}"
        for k in spec.primary_key
    )


@pytest.mark.parametrize("case", CASES)
def test_insert_then_noop_then_one_update(tmp_path: Path, case: str) -> None:
    spec, build, column, new_value = CASES[case]
    business: pa.Table = build()
    n = business.num_rows
    db = tmp_path / "wh.duckdb"
    wh = DuckDBWarehouse(db)
    if spec is FCT_FOOTPRINT:  # its view joins dim_country (the pipeline checks this)
        countries = transform_countries(fixture("countries.json"))
        wh.load(
            DIM_COUNTRY,
            add_audit_columns(countries, DIM_COUNTRY, "dims"),
            run_id="dims",
            source_file="dims",
        )

    # 1. first load into an empty core
    r1 = wh.load(spec, add_audit_columns(business, spec, "run1"), run_id="run1", source_file="f1")
    assert (r1.rows_in, r1.rows_inserted, r1.rows_updated) == (n, n, 0)

    # 2. same data, new run_id: nothing written, rows keep run1
    r2 = wh.load(spec, add_audit_columns(business, spec, "run2"), run_id="run2", source_file="f2")
    assert (r2.rows_in, r2.rows_inserted, r2.rows_updated) == (n, 0, 0)
    assert {r["_run_id"] for r in core(db, spec)} == {"run1"}

    # 3. one value changed: exactly that row is updated
    rows = business.to_pylist()
    rows[0][column] = new_value
    changed = pa.Table.from_pylist(rows, schema=spec.schema)
    where = key_filter(spec, rows[0])
    before = core(db, spec, where)[0]

    r3 = wh.load(spec, add_audit_columns(changed, spec, "run3"), run_id="run3", source_file="f3")
    assert (r3.rows_in, r3.rows_inserted, r3.rows_updated) == (n, 0, 1)

    after = core(db, spec, where)[0]
    assert after[column] == new_value
    assert after["_run_id"] == "run3"
    assert after["_updated_at"] > before["_updated_at"]
    assert after["_inserted_at"] == before["_inserted_at"]
    others = core(db, spec, f"NOT ({where})")
    assert {r["_run_id"] for r in others} == {"run1"}


class CountriesClient:
    def get(self, path: str) -> list[dict[str, Any]]:
        assert path == "countries"
        return fixture("countries.json")


def test_ctl_pipeline_run_gets_load_counts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LOCAL_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("DUCKDB_PATH", str(tmp_path / "wh.duckdb"))
    storage = LocalStorage(tmp_path / "data")

    run_extract("r1", "countries", storage=storage, client=CountriesClient())
    run_transform("r1", "countries", storage=storage)
    assert run_load("r1", "countries", storage=storage) == 157

    with duckdb.connect(str(tmp_path / "wh.duckdb"), read_only=True) as con:
        rows = con.execute(
            "SELECT step, rows_in, rows_out, rows_inserted, rows_updated "
            "FROM ops.ctl_pipeline_run WHERE run_id = 'r1' ORDER BY started_at"
        ).fetchall()
    assert rows == [
        ("extract", None, 158, None, None),
        ("transform", 158, 157, None, None),
        ("load", 157, 157, 157, 0),
    ]
