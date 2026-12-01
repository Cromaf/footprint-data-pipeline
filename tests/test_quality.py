"""Data quality checks: hard failures stop the step, soft ones only warn (no network)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from gfn_pipeline import pipeline
from gfn_pipeline.pipeline import run_extract, run_transform
from gfn_pipeline.quality import DataQualityError, validate_fct_footprint
from gfn_pipeline.schemas import FCT_FOOTPRINT
from gfn_pipeline.storage import LocalStorage
from gfn_pipeline.transform import transform_footprint

FIXTURES = Path(__file__).parent / "fixtures"


def fixture(name: str) -> list[dict[str, Any]]:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def footprint_rows() -> list[dict[str, Any]]:
    return transform_footprint(fixture("data_2010.json")).to_pylist()


def table(rows: list[dict[str, Any]]) -> pa.Table:
    return pa.Table.from_pylist(rows, schema=FCT_FOOTPRINT.schema)


def test_valid_fixture_passes() -> None:
    validate_fct_footprint(table(footprint_rows()))


# --- hard checks: one per failure, the step stops with a clear message ----------------------


def test_duplicate_primary_key_fails() -> None:
    rows = footprint_rows()
    with pytest.raises(DataQualityError, match=r"primary_key_unique \(dup_keys=1\)"):
        validate_fct_footprint(table([*rows, rows[0]]))


def test_year_out_of_range_fails() -> None:
    rows = footprint_rows()
    rows[0]["year"] = 2009
    with pytest.raises(DataQualityError, match=r"range:year \(outside \[2010, \d{4}\]: 1\)"):
        validate_fct_footprint(table(rows))


def test_negative_value_fails() -> None:
    rows = footprint_rows()
    rows[0]["value"] = -1.0
    with pytest.raises(DataQualityError, match=r"non_negative:value \(negative=1\)"):
        validate_fct_footprint(table(rows))


def test_missing_record_fails() -> None:
    rows = [r for r in footprint_rows() if r["record"] != "Population"]
    with pytest.raises(DataQualityError, match=r"expected_record:Population"):
        validate_fct_footprint(table(rows))


# --- through the real steps (temp folder + database, fixtures as the API) ------------------


class FixtureClient:
    """/years from the fixture; /data/all/<year>/... from data_<year>.json; others by name."""

    def __init__(self, *args: Any) -> None:
        pass

    def get_years(self) -> list[dict[str, Any]]:
        return fixture("years.json")

    def get(self, path: str) -> list[dict[str, Any]]:
        if path.startswith("data/all/"):
            return fixture(f"data_{path.split('/')[2]}.json")
        return fixture(f"{path}.json")


@pytest.fixture
def storage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> LocalStorage:
    monkeypatch.setenv("ENV", "local")
    monkeypatch.setenv("LOCAL_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("DUCKDB_PATH", str(tmp_path / "wh.duckdb"))
    monkeypatch.setattr(pipeline, "GFNClient", FixtureClient)
    return LocalStorage(tmp_path / "data")


def run_record(storage: LocalStorage, run_id: str, entity: str, step: str) -> dict[str, Any]:
    return json.loads(storage.read_bytes(f"runs/run_id={run_id}/{entity}_{step}.json"))


def test_hard_failure_fails_the_step_with_the_message(
    storage: LocalStorage, monkeypatch: pytest.MonkeyPatch
) -> None:
    run_extract("r1", "footprint", [2010], storage=storage)
    broken = [r | {"value": -1.0} if i == 0 else r for i, r in enumerate(fixture("data_2010.json"))]
    folder = run_record(storage, "r1", "footprint", "extract")["target_path"]
    storage.write_bytes(folder + "year=2010.json", json.dumps(broken).encode())

    with pytest.raises(DataQualityError):
        run_transform("r1", "footprint", storage=storage)

    record = run_record(storage, "r1", "footprint", "transform")
    assert record["status"] == "FAILED"
    assert "non_negative:value (negative=1)" in record["error_message"]


def test_soft_carbon_null_rate_warns_but_succeeds(storage: LocalStorage) -> None:
    run_extract("r2", "footprint", [2024], storage=storage)
    run_transform("r2", "footprint", storage=storage)

    record = run_record(storage, "r2", "footprint", "transform")
    assert record["status"] == "SUCCESS"
    warnings = json.loads(record["dq_warnings"])
    assert [w["check"] for w in warnings] == ["null_rate:carbon"]


def test_soft_duplicate_record_names_warn_but_succeed(storage: LocalStorage) -> None:
    run_extract("r3", "types", storage=storage)
    run_transform("r3", "types", storage=storage)

    record = run_record(storage, "r3", "types", "transform")
    assert record["status"] == "SUCCESS"
    warnings = json.loads(record["dq_warnings"])
    assert warnings == [{"check": "unique:record", "detail": "duplicates=['BiocapTotGHA']"}]
