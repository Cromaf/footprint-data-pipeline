"""GFN API client. Returns the JSON as received; shaping happens in transform.py."""

from __future__ import annotations

import logging
import time
from collections.abc import Iterable
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from gfn_pipeline.config import Settings

log = logging.getLogger(__name__)

_AUTH_USER = "any"


class GFNAPIError(RuntimeError):
    """Raised when the GFN API returns an unusable response."""


class GFNClient:
    def __init__(self, settings: Settings, session: requests.Session | None = None) -> None:
        if not settings.gfn_api_key:
            raise GFNAPIError("GFN_API_KEY is not set (use .env locally, Secrets Manager on AWS).")
        self._base_url = settings.gfn_base_url.rstrip("/") + "/"
        self._timeout = settings.http_timeout_s
        self._session = session or _build_session(settings.http_max_retries)
        self._session.auth = (_AUTH_USER, settings.gfn_api_key)

    def get_years(self) -> Any:
        return self.get("years")

    def get_countries(self) -> Any:
        return self.get("countries")

    def get_types(self) -> Any:
        return self.get("types")

    def get_data(
        self,
        year: int,
        codes: Iterable[str],
        countries: str | Iterable[str | int] = "all",
    ) -> Any:
        """GET /data/{countries}/{year}/{codes} for one year.

        `codes` are short type codes (EFCtot, EFCpc). One year per call because
        `all/all` is undocumented.
        """
        path = f"data/{_csv(countries)}/{int(year)}/{_csv(codes)}"
        return self.get(path)

    def get(self, path: str) -> Any:
        """GET any endpoint path (e.g. "countries") and return the parsed JSON."""
        url = self._base_url + path
        started = time.monotonic()
        resp = self._session.get(url, timeout=self._timeout)
        duration_ms = round((time.monotonic() - started) * 1000)
        log.info("gfn_request", extra={"path": path, "status": resp.status_code, "ms": duration_ms})
        # GFN returns 403 for missing or invalid credentials.
        if resp.status_code in (401, 403):
            raise GFNAPIError(f"{resp.status_code} for /{path}: check GFN_API_KEY.")
        resp.raise_for_status()
        try:
            return resp.json()
        except ValueError as exc:
            raise GFNAPIError(f"Non-JSON response for /{path}: {resp.text[:200]!r}") from exc


def _build_session(max_retries: int) -> requests.Session:
    """Session that retries 429/5xx with exponential backoff."""
    retry = Retry(
        total=max_retries,
        backoff_factor=1.0,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset({"GET"}),
        respect_retry_after_header=True,
        raise_on_status=False,
    )
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers.update({"Accept": "application/json"})
    return session


def _csv(value: str | Iterable[str | int]) -> str:
    if isinstance(value, str):
        return value
    return ",".join(str(v) for v in value)
