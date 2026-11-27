"""Client HTTP Open-Meteo (archive + forecast) — CDC §2.5.

- retries avec backoff exponentiel sur 429 / 5xx (respecte l'en-tête Retry-After) ;
- limitation de débit : délai minimal entre deux appels ;
- erreurs 4xx remontées avec la raison renvoyée par l'API (`{"error": true, "reason": ...}`) ;
- chaque réponse est renvoyée avec ses métadonnées de collecte (URL exacte, statut,
  horodatage UTC, durée, nombre de nouvelles tentatives) pour la traçabilité Bronze.

Les octets de la réponse ne sont jamais modifiés : ils sont stockés tels quels en Bronze.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from datetime import date, datetime, timezone

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from common import settings
from common.zones import Zone

RETRYABLE_STATUS = (429, 500, 502, 503, 504)


class OpenMeteoError(RuntimeError):
    def __init__(self, message: str, status: int | None = None, url: str | None = None):
        super().__init__(message)
        self.status = status
        self.url = url


@dataclass
class FetchResult:
    url: str
    status: int
    content: bytes
    fetched_at_utc: str
    elapsed_ms: int
    retry_count: int
    params: dict = field(default_factory=dict)

    def json(self):
        return json.loads(self.content.decode("utf-8"))


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _common_params(zone: Zone, model: str) -> dict:
    params = {
        "latitude": f"{zone.latitude:.4f}",
        "longitude": f"{zone.longitude:.4f}",
        "hourly": ",".join(settings.HOURLY_VARIABLES),
        "timezone": "GMT",            # tout en UTC (CDC §2.5)
        "timeformat": "iso8601",
        "temperature_unit": "celsius",
        "wind_speed_unit": "kmh",
        "precipitation_unit": "mm",
    }
    if model and model not in ("best_match", "auto"):
        params["models"] = model
    return params


def build_archive_params(zone: Zone, start: date, end: date,
                         model: str = settings.DEFAULT_MODEL) -> dict:
    if end < start:
        raise ValueError(f"end_date {end} < start_date {start}")
    params = _common_params(zone, model)
    params["start_date"] = start.isoformat()
    params["end_date"] = end.isoformat()
    return params


def build_forecast_params(zone: Zone, past_hours: int = 3, forecast_hours: int = 6,
                          model: str = settings.DEFAULT_MODEL) -> dict:
    params = _common_params(zone, model)
    params["current"] = ",".join(settings.HOURLY_VARIABLES)
    params["past_hours"] = str(past_hours)
    params["forecast_hours"] = str(forecast_hours)
    return params


class OpenMeteoClient:
    def __init__(self, min_interval_s: float = 1.0, max_retries: int = 5,
                 backoff_factor: float = 2.0, timeout: tuple[float, float] = (10, 90),
                 session: requests.Session | None = None):
        self.min_interval_s = min_interval_s
        self.timeout = timeout
        self._last_call = 0.0
        self.session = session or requests.Session()
        retry = Retry(
            total=max_retries,
            connect=max_retries,
            read=max_retries,
            status=max_retries,
            backoff_factor=backoff_factor,
            backoff_max=120,
            status_forcelist=RETRYABLE_STATUS,
            allowed_methods=frozenset({"GET"}),
            respect_retry_after_header=True,
            raise_on_status=False,
        )
        adapter = HTTPAdapter(max_retries=retry)
        self.session.mount("https://", adapter)
        self.session.mount("http://", adapter)
        self.session.headers.update({"User-Agent": settings.user_agent(),
                                     "Accept": "application/json"})

    def _throttle(self) -> None:
        wait = self.min_interval_s - (time.monotonic() - self._last_call)
        if wait > 0:
            time.sleep(wait)
        self._last_call = time.monotonic()

    def get(self, url: str, params: dict) -> FetchResult:
        self._throttle()
        started = time.monotonic()
        fetched_at = utc_now_iso()
        try:
            response = self.session.get(url, params=params, timeout=self.timeout)
        except requests.RequestException as exc:
            raise OpenMeteoError(f"Appel impossible après retries : {exc}", url=url) from exc
        elapsed_ms = int((time.monotonic() - started) * 1000)
        retries = getattr(getattr(response.raw, "retries", None), "history", None) or ()

        if response.status_code != 200:
            reason = response.text[:500]
            try:
                body = response.json()
                reason = body.get("reason", reason)
            except ValueError:
                pass
            raise OpenMeteoError(
                f"HTTP {response.status_code} : {reason}",
                status=response.status_code,
                url=response.url,
            )
        content = response.content
        try:
            body = json.loads(content.decode("utf-8"))
        except ValueError as exc:
            raise OpenMeteoError("Réponse non JSON", status=200, url=response.url) from exc
        if isinstance(body, dict) and body.get("error"):
            raise OpenMeteoError(f"Erreur API : {body.get('reason')}", status=200,
                                 url=response.url)
        return FetchResult(
            url=response.url,
            status=response.status_code,
            content=content,
            fetched_at_utc=fetched_at,
            elapsed_ms=elapsed_ms,
            retry_count=len(retries),
            params=dict(params),
        )

    def archive(self, zone: Zone, start: date, end: date,
                model: str = settings.DEFAULT_MODEL) -> FetchResult:
        return self.get(settings.OPEN_METEO_ARCHIVE_URL,
                        build_archive_params(zone, start, end, model))

    def forecast(self, zone: Zone, past_hours: int = 3, forecast_hours: int = 6,
                 model: str = settings.DEFAULT_MODEL) -> FetchResult:
        return self.get(settings.OPEN_METEO_FORECAST_URL,
                        build_forecast_params(zone, past_hours, forecast_hours, model))
