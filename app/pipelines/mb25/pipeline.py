from __future__ import annotations

import os
from datetime import datetime

from google.cloud import bigquery
from google.cloud import storage

from ...adapters.gcp.ops_repository import OpsRepository
from ...core.logger import log_event, utc_now
from ...core.settings import Settings
from .steps.enrich import enrich_records, write_local_parquet
from .steps.extract import run_extract
from .steps.load_raw_bq import run_load_raw_bq
from .steps.transform_analytics import ensure_analytics_dataset, run_analytics_transform
from .steps.write_raw_gcs import run_write_raw_gcs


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
    gcs_uri = ""
    local_parquet_path = ""

    ops.ensure_objects()
    ops.upsert_run_start()

    try:
        extract_started = utc_now()
        extract_result = run_extract(settings)
        rows_extracted = len(extract_result.records)
        extract_ended = utc_now()
        _record_step(
            ops=ops,
            step_name="extract_sap_mock",
            started_at=extract_started,
            ended_at=extract_ended,
            status="success",
            message=f"pages={extract_result.pages}",
            rows_affected=rows_extracted,
        )
        log_event(
            "INFO",
            "extraccion_completa",
            settings.run_id,
            rows_extracted=rows_extracted,
            pages=extract_result.pages,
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

        enrich_started = utc_now()
        enriched = enrich_records(
            extract_result.records,
            run_id=settings.run_id,
            source=settings.sap_mock_base_url,
        )
        local_parquet_path = write_local_parquet(
            enriched,
            local_tmp_dir=settings.local_tmp_dir,
            run_id=settings.run_id,
        )
        gcs_uri = run_write_raw_gcs(
            storage_client,
            settings=settings,
            local_parquet_path=local_parquet_path,
        )
        enrich_ended = utc_now()
        _record_step(
            ops=ops,
            step_name="write_gcs_raw",
            started_at=enrich_started,
            ended_at=enrich_ended,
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
        if local_parquet_path and os.path.exists(local_parquet_path):
            os.remove(local_parquet_path)
