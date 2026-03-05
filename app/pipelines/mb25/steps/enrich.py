from __future__ import annotations

import hashlib
from datetime import datetime
from typing import Any


FIELD_ORDER = [
    "MANDT",
    "RSNUM",
    "RSPOS",
    "MATNR",
    "WERKS",
    "LGORT",
    "CHARG",
    "BWART",
    "BDTER",
    "BDMNG",
    "ENMNG",
    "MEINS",
    "XLOEK",
    "KZEAR",
]
ENRICHED_COLUMNS = FIELD_ORDER + ["_run_id", "_ingestion_ts", "_source", "_row_hash"]


def _hash_row(row: dict[str, Any]) -> str:
    # Hash deterministico basado en el orden fijo de campos de negocio.
    source = "|".join(str(row.get(field, "")).strip() for field in FIELD_ORDER)
    return hashlib.sha256(source.encode("utf-8")).hexdigest()


def enrich_records(
    records: list[dict[str, Any]],
    *,
    run_id: str,
    source: str,
    ingestion_ts: datetime,
) -> list[dict[str, Any]]:
    enriched: list[dict[str, Any]] = []
    for row in records:
        # Normaliza todos los campos esperados a string para estabilizar schema en raw.
        normalized = {field: str(row.get(field, "")) for field in FIELD_ORDER}
        # Metadatos tecnicos para auditoria y deduplicacion/logica incremental.
        normalized["_run_id"] = run_id
        normalized["_ingestion_ts"] = ingestion_ts
        normalized["_source"] = source
        normalized["_row_hash"] = _hash_row(normalized)
        enriched.append(normalized)
    return enriched
