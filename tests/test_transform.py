"""transform.py on saved API responses (no network)."""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from gfn_pipeline.schemas import DIM_COUNTRY, FCT_FOOTPRINT
from gfn_pipeline.transform import row_hash, transform_countries, transform_footprint

FIXTURES = Path(__file__).parent / "fixtures"


def fixture(name: str) -> list[dict[str, Any]]:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def rows_where(table: pa.Table, **equals: Any) -> list[dict[str, Any]]:
    return [r for r in table.to_pylist() if all(r[k] == v for k, v in equals.items())]


# --- countries ----------------------------------------------------------------------------


def test_countries_drops_the_all_entry(caplog: pytest.LogCaptureFixture) -> None:
    raw = fixture("countries.json")
    assert len(raw) == 158 and any(r["countryCode"] == "all" for r in raw)

    with caplog.at_level(logging.INFO, logger="gfn_pipeline.transform"):
        table = transform_countries(raw)

    assert table.num_rows == 157
    (record,) = [r for r in caplog.records if r.getMessage() == "transform_countries"]
    assert (record.rows_in, record.rows_out, record.rows_filtered) == (158, 157, 1)


def test_countries_flags_and_types() -> None:
    table = transform_countries(fixture("countries.json"))

    assert table.schema == DIM_COUNTRY.schema
    assert table.schema.field("country_code").type == pa.int32()
    codes = table["country_code"].to_pylist()
    aggregates = table["is_aggregate"].to_pylist()
    assert all(agg == (code >= 1000) for code, agg in zip(codes, aggregates, strict=True))
    assert sum(aggregates) == 27
    assert rows_where(table, country_name="Sudan (former)")[0]["is_historical"] is True
    assert rows_where(table, country_name="Sudan")[0]["is_historical"] is False
    assert rows_where(table, country_name="World")[0]["is_aggregate"] is True


# --- footprint ----------------------------------------------------------------------------


def test_has_breakdown_true_when_all_components_present() -> None:
    table = transform_footprint(fixture("data_2010.json"))
    afghanistan = rows_where(table, country_code=2, record="EFConsTotGHA")[0]
    components = ["carbon", "crop_land", "grazing_land", "forest_land", "fishing_ground"]
    assert all(afghanistan[c] is not None for c in [*components, "builtup_land"])
    assert afghanistan["has_breakdown"] is True


def test_has_breakdown_false_for_2024_estimates() -> None:
    table = transform_footprint(fixture("data_2024.json"))
    countries = [
        r for r in table.to_pylist() if r["country_code"] < 1000 and r["record"] != "Population"
    ]
    assert countries and all(r["has_breakdown"] is False for r in countries)
    assert all(r["carbon"] is None for r in countries)


def test_has_breakdown_null_for_population() -> None:
    table = transform_footprint(fixture("data_2010.json"))
    population = rows_where(table, record="Population")
    assert len(population) == 127
    assert all(r["has_breakdown"] is None for r in population)


def test_schema_holds_when_carbon_is_all_null() -> None:
    estimates = [r for r in fixture("data_2024.json") if r["carbon"] is None]
    table = transform_footprint(estimates)

    assert table.schema == FCT_FOOTPRINT.schema
    assert table.schema.field("carbon").type == pa.float64()
    assert table["carbon"].null_count == table.num_rows
    assert set(table["has_breakdown"].to_pylist()) <= {None, False}


# --- row_hash -----------------------------------------------------------------------------

COLUMNS = ["name", "value", "carbon"]
ROW = {"name": "France", "value": 4.666028469874, "carbon": 2.5}


def test_row_hash_is_stable_for_same_values() -> None:
    assert row_hash(dict(ROW), COLUMNS) == row_hash(dict(ROW), COLUMNS)


def test_row_hash_changes_when_a_value_changes() -> None:
    assert row_hash(ROW, COLUMNS) != row_hash(ROW | {"carbon": 2.6}, COLUMNS)


def test_row_hash_distinguishes_null_from_zero() -> None:
    assert row_hash(ROW | {"carbon": None}, COLUMNS) != row_hash(ROW | {"carbon": 0.0}, COLUMNS)


def test_row_hash_ignores_float_noise_below_precision() -> None:
    noisy = ROW | {"value": ROW["value"] + 1e-13}
    assert row_hash(noisy, COLUMNS) == row_hash(ROW, COLUMNS)
