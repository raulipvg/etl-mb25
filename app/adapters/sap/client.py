from __future__ import annotations

import time
from typing import Any, Iterator

import httpx

from ...core.settings import Settings


def iter_mb25_pages(settings: Settings) -> Iterator[list[dict[str, Any]]]:
    # Header para autenticar SAP.
    headers: dict[str, str] = {}
    if settings.sap_mock_token:
        headers["X-Mock-Token"] = settings.sap_mock_token

    # Payload base comun para la extraccion.
    payload: dict[str, Any] = {
        "from_date": settings.sap_from_date,
        "to_date": settings.sap_to_date,
        "page_size": settings.sap_page_size,
    }
    # Filtros: solo se envian cuando vienen configurados.
    if settings.sap_werks:
        payload["werks"] = settings.sap_werks
    if settings.sap_lgort:
        payload["lgort"] = settings.sap_lgort
    if settings.sap_matnr:
        payload["matnr"] = settings.sap_matnr
    if settings.sap_bwart:
        payload["bwart"] = settings.sap_bwart

    pages = 0
    next_token: str | None = None

    with httpx.Client(timeout=settings.request_timeout_seconds) as client:
        while True:
            pages += 1
            # Guarda defensiva para evitar loops infinitos de paginacion.
            if pages > settings.max_pages:
                raise RuntimeError(f"SAP max pages exceeded ({settings.max_pages})")

            request_payload = payload.copy()
            request_payload["page_token"] = next_token

            response: httpx.Response | None = None
            for attempt in range(1, settings.request_retry_attempts + 1):
                # Retry solo para errores transitorios del servidor.
                response = client.post(
                    f"{settings.sap_mock_base_url}/rfc/Z_MB25_EXTRACT",
                    json=request_payload,
                    headers=headers,
                )
                if response.status_code not in {500, 502, 503, 504}:
                    break
                if attempt < settings.request_retry_attempts:
                    # Backoff exponencial acotado por un maximo configurable.
                    backoff = min(
                        settings.request_retry_backoff_seconds * (2 ** (attempt - 1)),
                        settings.request_retry_max_backoff_seconds,
                    )
                    time.sleep(backoff)
            assert response is not None
            response.raise_for_status()
            body = response.json()

            page_records = body.get("records", [])
            if page_records is None:
                page_records = []
            yield page_records

            # Si no hay token de siguiente pagina, termina la extraccion.
            next_token = body.get("next_page_token")
            if not next_token:
                break
