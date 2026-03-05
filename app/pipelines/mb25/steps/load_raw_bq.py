from __future__ import annotations

from google.cloud import bigquery

from ....adapters.gcp.raw_repository import ensure_raw_dataset_and_table, load_raw_from_gcs
from ....core.settings import Settings


def run_load_raw_bq(
    client: bigquery.Client,
    *,
    settings: Settings,
    gcs_uri: str,
) -> str:
    raw_table_id = ensure_raw_dataset_and_table(client, settings)
    _ = load_raw_from_gcs(
        client,
        gcs_uri=gcs_uri,
        destination_table_id=raw_table_id,
    )
    return raw_table_id
