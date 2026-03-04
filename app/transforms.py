from __future__ import annotations

from pathlib import Path

from google.cloud import bigquery

from .config import Settings


SQL_DIR = Path(__file__).resolve().parent / "sql"


def _render(template_name: str, **kwargs: str) -> str:
    template = (SQL_DIR / template_name).read_text(encoding="utf-8")
    return template.format(**kwargs)


def ensure_transform_datasets(client: bigquery.Client, settings: Settings) -> None:
    for dataset_name in (settings.staging_dataset, settings.analytics_dataset):
        dataset_id = f"{settings.project_id}.{dataset_name}"
        dataset = bigquery.Dataset(dataset_id)
        dataset.location = settings.region
        client.create_dataset(dataset, exists_ok=True)


def run_staging_transform(client: bigquery.Client, settings: Settings) -> None:
    query = _render(
        "staging_transform.sql",
        project=settings.project_id,
        raw_dataset=settings.raw_dataset,
        raw_table=settings.raw_table,
        staging_dataset=settings.staging_dataset,
        staging_table=settings.staging_table,
    )
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("run_id", "STRING", settings.run_id),
        ]
    )
    client.query(query, job_config=job_config).result()


def run_analytics_transform(client: bigquery.Client, settings: Settings) -> None:
    query = _render(
        "analytics_transform.sql",
        project=settings.project_id,
        staging_dataset=settings.staging_dataset,
        staging_table=settings.staging_table,
        analytics_dataset=settings.analytics_dataset,
        analytics_table=settings.analytics_table,
    )
    client.query(query).result()
