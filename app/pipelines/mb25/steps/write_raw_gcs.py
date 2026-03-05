from __future__ import annotations

from google.cloud import storage

from ....adapters.gcp.storage import build_gcs_path, upload_file_to_gcs
from ....core.settings import Settings


def run_write_raw_gcs(
    storage_client: storage.Client,
    *,
    settings: Settings,
    local_parquet_path: str,
) -> str:
    gcs_path = build_gcs_path(settings, settings.run_id)
    return upload_file_to_gcs(
        storage_client,
        bucket_name=settings.gcs_raw_bucket,
        source_path=local_parquet_path,
        destination_path=gcs_path,
    )
