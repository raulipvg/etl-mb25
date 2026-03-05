from __future__ import annotations

from google.cloud import bigquery

from ...core.settings import Settings


def ensure_raw_dataset_and_table(client: bigquery.Client, settings: Settings) -> str:
    # Asegura la existencia del dataset raw en la region configurada.
    dataset_id = f"{settings.project_id}.{settings.raw_dataset}"
    dataset = bigquery.Dataset(dataset_id)
    dataset.location = settings.region
    client.create_dataset(dataset, exists_ok=True)

    # Define schema raw tipado principalmente como STRING para reflejar payload fuente.
    table_id = f"{settings.project_id}.{settings.raw_dataset}.{settings.raw_table}"
    schema = [
        bigquery.SchemaField("MANDT", "STRING"),
        bigquery.SchemaField("RSNUM", "STRING"),
        bigquery.SchemaField("RSPOS", "STRING"),
        bigquery.SchemaField("MATNR", "STRING"),
        bigquery.SchemaField("WERKS", "STRING"),
        bigquery.SchemaField("LGORT", "STRING"),
        bigquery.SchemaField("CHARG", "STRING"),
        bigquery.SchemaField("BWART", "STRING"),
        bigquery.SchemaField("BDTER", "STRING"),
        bigquery.SchemaField("BDMNG", "STRING"),
        bigquery.SchemaField("ENMNG", "STRING"),
        bigquery.SchemaField("MEINS", "STRING"),
        bigquery.SchemaField("XLOEK", "STRING"),
        bigquery.SchemaField("KZEAR", "STRING"),
        bigquery.SchemaField("_run_id", "STRING"),
        bigquery.SchemaField("_ingestion_ts", "TIMESTAMP"),
        bigquery.SchemaField("_source", "STRING"),
        bigquery.SchemaField("_row_hash", "STRING"),
    ]

    table = bigquery.Table(table_id, schema=schema)
    # Particion por fecha de ingestion para reducir costo de lectura historica.
    table.time_partitioning = bigquery.TimePartitioning(
        type_=bigquery.TimePartitioningType.DAY,
        field="_ingestion_ts",
    )
    # Clustering orientado a consultas frecuentes por centro/material/reserva.
    table.clustering_fields = ["WERKS", "MATNR", "RSNUM"]
    client.create_table(table, exists_ok=True)
    return table_id


def load_raw_from_gcs(
    client: bigquery.Client,
    *,
    gcs_uri: str,
    destination_table_id: str,
) -> int:
    # Carga parquet en modo append para mantener historico de ejecuciones.
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
    )
    job = client.load_table_from_uri(gcs_uri, destination_table_id, job_config=job_config)
    # Bloquea hasta finalizar para garantizar consistencia antes del siguiente paso.
    job.result()
    destination = client.get_table(destination_table_id)
    return destination.num_rows
