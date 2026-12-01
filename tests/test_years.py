"""Year window of the footprint extract, driven by the /years fixture (no network)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import duckdb
import pytest

from gfn_pipeline.config import Settings
from gfn_pipeline.pipeline import (
    YearsNotAvailableError,
    _footprint_plan,
    run_extract,
    run_transform,
)
from gfn_pipeline.storage import LocalStorage

FIXTURES = Path(__file__).parent / "fixtures"
YEARS = json.loads((FIXTURES / "years.json").read_text(encoding="utf-8"))  # 1961-2025


class FakeClient:
    """Stands in for GFNClient: /years from the fixture, one tiny row per /data call."""

    def __init__(self) -> None:
        self.paths: list[str] = []

    def get_years(self) -> list[dict[str, Any]]:
        self.paths.append("years")
        return YEARS

    def get(self, path: str) -> list[dict[str, Any]]:
        self.paths.append(path)
        year = int(path.split("/")[2])
        return [
            {"countryCode": 2, "year": year, "record": record, "value": 1.0, "score": "3A"}
            for record in ("EFConsTotGHA", "EFConsPerCap", "Population")
        ]


def test_default_window_is_start_year_to_max_year() -> None:
    plan = _footprint_plan(FakeClient(), Settings(), None)
    assert plan.params["years"] == list(range(2010, 2026))
    assert plan.requests[0] == ("year=2010.json", "data/all/2010/EFCtot,EFCpc,pop")
    assert plan.prefetched == {"years.json": YEARS}


def test_years_override_inside_range() -> None:
    plan = _footprint_plan(FakeClient(), Settings(), list(range(2015, 2021)))
    assert plan.params["years"] == [2015, 2016, 2017, 2018, 2019, 2020]
    assert [name for name, _ in plan.requests] == [f"year={y}.json" for y in range(2015, 2021)]


def test_missing_year_fails_with_clear_message() -> None:
    with pytest.raises(YearsNotAvailableError) as exc:
        _footprint_plan(FakeClient(), Settings(), [2024, 2025, 2026])
    assert str(exc.value) == "Requested years not available from GFN: 2026. Available: 1961-2025."


def test_extract_saves_years_json_and_records_params(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("LOCAL_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("DUCKDB_PATH", str(tmp_path / "wh.duckdb"))
    storage = LocalStorage(tmp_path / "data")
    client = FakeClient()

    folder = run_extract("run1", "footprint", [2020, 2021], storage=storage, client=client)

    assert client.paths.count("years") == 1
    files = sorted(k.rsplit("/", 1)[-1] for k in storage.list_keys(folder))
    assert files == ["year=2020.json", "year=2021.json", "years.json"]
    assert json.loads(storage.read_bytes(folder + "years.json")) == YEARS

    with duckdb.connect(str(tmp_path / "wh.duckdb"), read_only=True) as con:
        params = con.execute(
            "SELECT params FROM ops.ctl_pipeline_run WHERE run_id = 'run1' AND step = 'extract'"
        ).fetchone()[0]
    assert json.loads(params)["years"] == [2020, 2021]

    # years.json is context, not data: transform reads only the year=*.json files.
    processed = run_transform("run1", "footprint", storage=storage)
    run = json.loads(storage.read_bytes("runs/run_id=run1/footprint_transform.json"))
    assert run["rows_in"] == 6 and processed.endswith("fct_footprint.parquet")
