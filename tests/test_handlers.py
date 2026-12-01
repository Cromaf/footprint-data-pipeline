"""Lambda handlers with ENV=local, fixtures instead of the API (no network)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from gfn_pipeline import config, handlers, pipeline
from gfn_pipeline.config import Settings

FIXTURES = Path(__file__).parent / "fixtures"


class FixtureClient:
    def __init__(self, settings: Settings) -> None:
        pass

    def get(self, path: str) -> list[dict[str, Any]]:
        return json.loads((FIXTURES / f"{path}.json").read_text(encoding="utf-8"))


@pytest.fixture
def local_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("ENV", "local")
    monkeypatch.setenv("LOCAL_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("DUCKDB_PATH", str(tmp_path / "wh.duckdb"))
    monkeypatch.setattr(pipeline, "GFNClient", FixtureClient)
    return tmp_path


def test_handlers_run_each_step_and_return_counts(local_env: Path) -> None:
    event = {"run_id": "exec-1", "entity": "countries"}

    assert handlers.extract_handler(event, None) == {
        "run_id": "exec-1",
        "entity": "countries",
        "step": "extract",
        "status": "SUCCESS",
        "rows_in": None,
        "rows_out": 158,
        "rows_inserted": None,
        "rows_updated": None,
    }
    assert handlers.transform_handler(event, None)["rows_out"] == 157
    assert handlers.load_handler(event, None) == {
        "run_id": "exec-1",
        "entity": "countries",
        "step": "load",
        "status": "SUCCESS",
        "rows_in": 157,
        "rows_out": 157,
        "rows_inserted": 157,
        "rows_updated": 0,
    }


@pytest.mark.parametrize(
    "event",
    [
        {"run_id": "bad/id", "entity": "countries"},
        {"run_id": "ok", "entity": "unknown"},
        {"run_id": "ok", "entity": "footprint", "years": "2020"},
    ],
)
def test_invalid_events_are_rejected(local_env: Path, event: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        handlers.extract_handler(event, None)


def test_failed_step_raises_so_step_functions_can_retry(local_env: Path) -> None:
    with pytest.raises(Exception, match="No successful extract"):
        handlers.transform_handler({"run_id": "never-extracted", "entity": "types"}, None)


class FakeSecrets:
    def __init__(self) -> None:
        self.calls = 0

    def get_secret_value(self, SecretId: str) -> dict[str, str]:  # noqa: N803 (boto3 name)
        self.calls += 1
        return {"SecretString": f"value-of-{SecretId}"}


def test_api_key_from_secrets_manager(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = FakeSecrets()
    monkeypatch.setattr(config, "_secrets_client", lambda: fake)
    monkeypatch.delenv("GFN_API_KEY", raising=False)
    monkeypatch.setenv("GFN_API_KEY_SECRET_ID", "gfn/api-key")
    config.get_secret.cache_clear()

    assert Settings.from_env().gfn_api_key == "value-of-gfn/api-key"
    Settings.from_env()
    assert fake.calls == 1  # cached: one Secrets Manager call per process
    config.get_secret.cache_clear()
