from __future__ import annotations

from datetime import datetime, timezone

from google.cloud import storage

from ...core.settings import Settings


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
