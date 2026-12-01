"""Settings read from environment variables (ENV=local | aws)."""

from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass, field
from pathlib import Path

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:  # pragma: no cover
    pass


# API requests use the short code; responses return the record name.
RECORD_BY_CODE: dict[str, str] = {
    "EFCtot": "EFConsTotGHA",
    "EFCpc": "EFConsPerCap",
    "pop": "Population",
}
# Records that have a land-type breakdown (carbon, crop_land, ...). Population does not.
FOOTPRINT_RECORDS = frozenset({"EFConsTotGHA", "EFConsPerCap"})


@dataclass(frozen=True)
class Settings:
    env: str = "local"
    gfn_base_url: str = "https://api.footprintnetwork.org/v1/"
    gfn_api_key: str = field(default="", repr=False)
    http_timeout_s: float = 30.0
    http_max_retries: int = 5
    start_year: int = 2010
    record_codes: tuple[str, ...] = tuple(RECORD_BY_CODE)
    local_data_dir: Path = Path("./data")
    duckdb_path: Path = Path("./data/warehouse.duckdb")
    s3_bucket: str = ""

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            env=os.getenv("ENV", "local"),
            gfn_base_url=os.getenv("GFN_BASE_URL", cls.gfn_base_url),
            gfn_api_key=os.getenv("GFN_API_KEY", ""),
            http_timeout_s=float(os.getenv("HTTP_TIMEOUT_S", cls.http_timeout_s)),
            http_max_retries=int(os.getenv("HTTP_MAX_RETRIES", cls.http_max_retries)),
            start_year=int(os.getenv("START_YEAR", cls.start_year)),
            local_data_dir=Path(os.getenv("LOCAL_DATA_DIR", cls.local_data_dir)),
            duckdb_path=Path(os.getenv("DUCKDB_PATH", cls.duckdb_path)),
            s3_bucket=os.getenv("S3_BUCKET", ""),
        )


_LOG_RECORD_ATTRS = set(vars(logging.makeLogRecord({}))) | {"message", "asctime"}


class JsonFormatter(logging.Formatter):
    """One JSON object per line, including `extra` fields (queryable in CloudWatch)."""

    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "ts": self.formatTime(record, "%Y-%m-%dT%H:%M:%S"),
            "level": record.levelname,
            "logger": record.name,
            "event": record.getMessage(),
        }
        payload.update({k: v for k, v in vars(record).items() if k not in _LOG_RECORD_ATTRS})
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def configure_logging(level: str | None = None) -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    level = level or os.getenv("LOG_LEVEL", "INFO")
    logging.basicConfig(level=level, handlers=[handler], force=True)
