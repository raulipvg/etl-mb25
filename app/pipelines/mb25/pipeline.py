from __future__ import annotations

import os
from datetime import datetime
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from google.cloud import bigquery
from google.cloud import storage

from ...adapters.gcp.ops_repository import OpsRepository
from ...core.logger import log_event, utc_now
from ...core.settings import Settings
from .steps.enrich import ENRICHED_COLUMNS, FIELD_ORDER, enrich_records
from .steps.extract import run_extract_pages
from .steps.load_raw_bq import run_load_raw_bq
from .steps.transform_analytics import ensure_analytics_dataset, run_analytics_transform
from .steps.write_raw_gcs import run_write_raw_gcs

PARQUET_SCHEMA = pa.schema(
    [pa.field(field, pa.string()) for field in FIELD_ORDER]
    + [
        pa.field("_run_id", pa.string()),
        pa.field("_ingestion_ts", pa.timestamp("us")),
        pa.field("_source", pa.string()),
        pa.field("_row_hash", pa.string()),
    ]
)


def _record_step(
    *,
    ops: OpsRepository,
    step_name: str,
    started_at: datetime,
    ended_at: datetime,
    status: str,
    message: str,
    rows_affected: int | None = None,
) -> None:
    ops.log_step(
        step_name=step_name,
        status=status,
        started_at=started_at,
        ended_at=ended_at,
        message=message,
        rows_affected=rows_affected,
    )


def _chunk_to_table(records: list[dict[str, Any]]) -> pa.Table:
    df = pd.DataFrame(records, columns=ENRICHED_COLUMNS)
    df["_ingestion_ts"] = pd.to_datetime(df["_ingestion_ts"], utc=True).dt.tz_convert(None)
    return pa.Table.from_pandas(df, schema=PARQUET_SCHEMA, preserve_index=False)


def run_pipeline(settings: Settings) -> None:
    log_event(
        "INFO",
        "etl_inicio",
        settings.run_id,
        trigger_type=settings.trigger_type,
        requested_by=settings.requested_by,
    )

    bq_client = bigquery.Client(project=settings.project_id)
    storage_client = storage.Client(project=settings.project_id)
    ops = OpsRepository(bq_client, settings)

    rows_extracted = 0
    rows_loaded_raw = 0
    pages = 0
    gcs_uri = ""
    local_parquet_path = ""
    parquet_writer: pq.ParquetWriter | None = None
    run_ingestion_ts = utc_now()
    extract_buffer: list[dict[str, Any]] = []

    ops.ensure_objects()
    ops.upsert_run_start()

    try:
        def _flush_chunk(records: list[dict[str, Any]]) -> None:
            nonlocal parquet_writer, local_parquet_path
            if not records:
                return
            enriched_chunk = enrich_records(
                records,
                run_id=settings.run_id,
                source=settings.sap_mock_base_url,
                ingestion_ts=run_ingestion_ts,
            )
            if parquet_writer is None:
                os.makedirs(settings.local_tmp_dir, exist_ok=True)
                local_parquet_path = os.path.join(
                    settings.local_tmp_dir,
                    f"mb25_{settings.run_id}.parquet",
                )
                parquet_writer = pq.ParquetWriter(local_parquet_path, schema=PARQUET_SCHEMA)
            parquet_writer.write_table(_chunk_to_table(enriched_chunk))

        extract_started = utc_now()
        for page_records in run_extract_pages(settings):
            pages += 1
            rows_extracted += len(page_records)
            if page_records:
                extract_buffer.extend(page_records)
                if len(extract_buffer) >= settings.enrich_chunk_rows:
                    _flush_chunk(extract_buffer)
                    extract_buffer.clear()

        if extract_buffer:
            _flush_chunk(extract_buffer)
            extract_buffer.clear()

        if parquet_writer is not None:
            parquet_writer.close()
            parquet_writer = None

        extract_ended = utc_now()
        _record_step(
            ops=ops,
            step_name="extract_sap_mock",
            started_at=extract_started,
            ended_at=extract_ended,
            status="success",
            message=f"pages={pages}",
            rows_affected=rows_extracted,
        )
        log_event(
            "INFO",
            "extraccion_completa",
            settings.run_id,
            rows_extracted=rows_extracted,
            pages=pages,
        )

        if rows_extracted == 0 and settings.fail_on_zero_rows:
            raise RuntimeError("No se extrajeron filas desde la fuente")

        if rows_extracted == 0:
            no_data_time = utc_now()
            _record_step(
                ops=ops,
                step_name="no_data",
                started_at=no_data_time,
                ended_at=no_data_time,
                status="success",
                message="No se extrajeron filas. El pipeline finalizo sin carga.",
                rows_affected=0,
            )
            ops.complete_run(
                status="success",
                rows_extracted=0,
                rows_loaded_raw=0,
                gcs_uri="",
            )
            log_event("INFO", "etl_exitoso_sin_datos", settings.run_id)
            return

        if not local_parquet_path:
            raise RuntimeError("No se genero archivo parquet local para carga raw")

        write_started = utc_now()
        gcs_uri = run_write_raw_gcs(
            storage_client,
            settings=settings,
            local_parquet_path=local_parquet_path,
        )
        write_ended = utc_now()
        _record_step(
            ops=ops,
            step_name="write_gcs_raw",
            started_at=write_started,
            ended_at=write_ended,
            status="success",
            message=gcs_uri,
            rows_affected=rows_extracted,
        )
        log_event("INFO", "raw_gcs_cargado", settings.run_id, gcs_uri=gcs_uri)

        load_started = utc_now()
        raw_table_id = run_load_raw_bq(
            bq_client,
            settings=settings,
            gcs_uri=gcs_uri,
        )
        rows_loaded_raw = rows_extracted
        load_ended = utc_now()
        _record_step(
            ops=ops,
            step_name="load_bq_raw",
            started_at=load_started,
            ended_at=load_ended,
            status="success",
            message=raw_table_id,
            rows_affected=rows_loaded_raw,
        )
        log_event(
            "INFO",
            "raw_bq_cargado",
            settings.run_id,
            table=raw_table_id,
            rows_loaded=rows_loaded_raw,
        )

        if settings.enable_transforms:
            ensure_analytics_dataset(bq_client, settings)

            analytics_started = utc_now()
            run_analytics_transform(bq_client, settings)
            analytics_ended = utc_now()
            _record_step(
                ops=ops,
                step_name="transform_analytics",
                started_at=analytics_started,
                ended_at=analytics_ended,
                status="success",
                message=(
                    f"{settings.project_id}.{settings.analytics_dataset}."
                    f"{settings.analytics_table}"
                ),
            )

        ops.complete_run(
            status="success",
            rows_extracted=rows_extracted,
            rows_loaded_raw=rows_loaded_raw,
            gcs_uri=gcs_uri,
        )
        log_event("INFO", "etl_exitoso", settings.run_id)

    except Exception as exc:  # noqa: BLE001
        failed_ended_at = utc_now()
        _record_step(
            ops=ops,
            step_name="etl_failure",
            started_at=failed_ended_at,
            ended_at=failed_ended_at,
            status="failed",
            message=str(exc),
        )
        ops.complete_run(
            status="failed",
            rows_extracted=rows_extracted,
            rows_loaded_raw=rows_loaded_raw,
            gcs_uri=gcs_uri,
            error_code=exc.__class__.__name__,
            error_message=str(exc),
        )
        log_event("ERROR", "etl_fallido", settings.run_id, error=str(exc))
        raise
    finally:
        if parquet_writer is not None:
            parquet_writer.close()
        if local_parquet_path and os.path.exists(local_parquet_path):
            os.remove(local_parquet_path)
