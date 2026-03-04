from __future__ import annotations

import hashlib
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
from google.cloud import storage

from .config import Settings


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


def _hash_row(row: dict[str, Any]) -> str:
    source = "|".join(str(row.get(field, "")).strip() for field in FIELD_ORDER)
    return hashlib.sha256(source.encode("utf-8")).hexdigest()


def enrich_records(records: list[dict[str, Any]], run_id: str, source: str) -> list[dict[str, Any]]:
    ingestion_ts = datetime.now(timezone.utc)
    enriched: list[dict[str, Any]] = []
    for row in records:
        normalized = {field: str(row.get(field, "")) for field in FIELD_ORDER}
        normalized["_run_id"] = run_id
        normalized["_ingestion_ts"] = ingestion_ts
        normalized["_source"] = source
        normalized["_row_hash"] = _hash_row(normalized)
        enriched.append(normalized)
    return enriched


def write_local_parquet(
    records: list[dict[str, Any]],
    *,
    local_tmp_dir: str,
    run_id: str,
) -> str:
    Path(local_tmp_dir).mkdir(parents=True, exist_ok=True)
    local_path = os.path.join(local_tmp_dir, f"mb25_{run_id}.parquet")
    columns = FIELD_ORDER + ["_run_id", "_ingestion_ts", "_source", "_row_hash"]
    if records:
        df = pd.DataFrame(records)
    else:
        df = pd.DataFrame(columns=columns)
    # BigQuery load from Parquet is stable with timestamp micros (not nanos).
    if "_ingestion_ts" in df.columns:
        df["_ingestion_ts"] = pd.to_datetime(df["_ingestion_ts"], utc=True).dt.tz_convert(None)
    df.to_parquet(
        local_path,
        index=False,
        coerce_timestamps="us",
        allow_truncated_timestamps=True,
    )
    return local_path


def upload_file_to_gcs(
    storage_client: storage.Client,
    *,
    bucket_name: str,
    source_path: str,
    destination_path: str,
) -> str:
    bucket = storage_client.bucket(bucket_name)
    blob = bucket.blob(destination_path)
    blob.upload_from_filename(source_path)
    return f"gs://{bucket_name}/{destination_path}"


def build_gcs_path(settings: Settings, run_id: str) -> str:
    extract_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    return (
        f"{settings.gcs_raw_prefix}/extract_date={extract_date}/"
        f"run_id={run_id}/mb25.parquet"
    )
