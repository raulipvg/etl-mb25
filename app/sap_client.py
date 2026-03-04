from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any

import httpx

from .config import Settings


@dataclass
class ExtractResult:
    records: list[dict[str, Any]]
    pages: int


def extract_mb25_records(settings: Settings) -> ExtractResult:
    headers: dict[str, str] = {}
    if settings.sap_mock_token:
        headers["X-Mock-Token"] = settings.sap_mock_token

    payload: dict[str, Any] = {
        "from_date": settings.sap_from_date,
        "to_date": settings.sap_to_date,
        "page_size": settings.sap_page_size,
    }
    if settings.sap_werks:
        payload["werks"] = settings.sap_werks
    if settings.sap_lgort:
        payload["lgort"] = settings.sap_lgort
    if settings.sap_matnr:
        payload["matnr"] = settings.sap_matnr
    if settings.sap_bwart:
        payload["bwart"] = settings.sap_bwart

    all_records: list[dict[str, Any]] = []
    pages = 0
    next_token: str | None = None

    with httpx.Client(timeout=settings.request_timeout_seconds) as client:
        while True:
            pages += 1
            if pages > settings.max_pages:
                raise RuntimeError(f"SAP max pages exceeded ({settings.max_pages})")

            request_payload = payload.copy()
            request_payload["page_token"] = next_token

            response: httpx.Response | None = None
            for attempt in range(1, settings.request_retry_attempts + 1):
                response = client.post(
                    f"{settings.sap_mock_base_url}/rfc/Z_MB25_EXTRACT",
                    json=request_payload,
                    headers=headers,
                )
                # Retry only transient server-side failures.
                if response.status_code not in {500, 502, 503, 504}:
                    break
                if attempt < settings.request_retry_attempts:
                    backoff = min(
                        settings.request_retry_backoff_seconds * (2 ** (attempt - 1)),
                        settings.request_retry_max_backoff_seconds,
                    )
                    time.sleep(backoff)
            assert response is not None
            response.raise_for_status()
            body = response.json()

            page_records = body.get("records", [])
            all_records.extend(page_records)

            next_token = body.get("next_page_token")
            if not next_token:
                break

    return ExtractResult(records=all_records, pages=pages)
