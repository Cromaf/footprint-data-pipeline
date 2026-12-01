"""Settings read from environment variables (ENV=local | aws)."""

from __future__ import annotations

import functools
import json
import logging
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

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
    snowflake_account: str = ""
    snowflake_user: str = ""
    snowflake_password: str = field(default="", repr=False)
    snowflake_role: str = ""
    snowflake_warehouse: str = ""
    snowflake_database: str = ""

    @classmethod
    def from_env(cls) -> Settings:
        """Secrets come from the environment locally (.env) or, on AWS, from Secrets
        Manager when <NAME>_SECRET_ID is set (e.g. GFN_API_KEY_SECRET_ID)."""
        return cls(
            env=os.getenv("ENV", "local"),
            gfn_base_url=os.getenv("GFN_BASE_URL", cls.gfn_base_url),
            gfn_api_key=_secret_env("GFN_API_KEY"),
            http_timeout_s=float(os.getenv("HTTP_TIMEOUT_S", cls.http_timeout_s)),
            http_max_retries=int(os.getenv("HTTP_MAX_RETRIES", cls.http_max_retries)),
            start_year=int(os.getenv("START_YEAR", cls.start_year)),
            local_data_dir=Path(os.getenv("LOCAL_DATA_DIR", cls.local_data_dir)),
            duckdb_path=Path(os.getenv("DUCKDB_PATH", cls.duckdb_path)),
            s3_bucket=os.getenv("S3_BUCKET", ""),
            snowflake_account=os.getenv("SNOWFLAKE_ACCOUNT", ""),
            snowflake_user=os.getenv("SNOWFLAKE_USER", ""),
            snowflake_password=_secret_env("SNOWFLAKE_PASSWORD"),
            snowflake_role=os.getenv("SNOWFLAKE_ROLE", ""),
            snowflake_warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", ""),
            snowflake_database=os.getenv("SNOWFLAKE_DATABASE", ""),
        )


def _secret_env(name: str) -> str:
    """Value of env var `name`, else of the Secrets Manager secret `<name>_SECRET_ID`."""
    if value := os.getenv(name):
        return value
    if secret_id := os.getenv(f"{name}_SECRET_ID"):
        return get_secret(secret_id)
    return ""


@functools.cache
def get_secret(secret_id: str) -> str:
    """SecretString of a Secrets Manager secret, fetched once per process."""
    return _secrets_client().get_secret_value(SecretId=secret_id)["SecretString"]


def _secrets_client() -> Any:
    import boto3

    return boto3.client("secretsmanager")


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
