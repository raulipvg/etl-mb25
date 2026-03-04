from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from typing import Any

from google.cloud import bigquery
from google.cloud import storage

from .config import Settings
from .ops import OpsRepository
from .raw_load import ensure_raw_dataset_and_table, load_raw_from_gcs
from .sap_client import extract_mb25_records
from .storage_io import build_gcs_path, enrich_records, upload_file_to_gcs, write_local_parquet
from .transforms import (
    ensure_transform_datasets,
    run_analytics_transform,
    run_staging_transform,
)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _log(level: str, event: str, run_id: str, **kwargs: Any) -> None:
    payload = {
        "timestamp": _utc_now().isoformat(),
        "level": level,
        "event": event,
        "run_id": run_id,
    }
    payload.update(kwargs)
    print(json.dumps(payload), flush=True)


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


def run() -> None:
    settings = Settings.from_env()
    _log(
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
        extract_started = _utc_now()
        extract_result = extract_mb25_records(settings)
        rows_extracted = len(extract_result.records)
        extract_ended = _utc_now()
        _record_step(
            ops=ops,
            step_name="extract_sap_mock",
            started_at=extract_started,
            ended_at=extract_ended,
            status="success",
            message=f"pages={extract_result.pages}",
            rows_affected=rows_extracted,
        )
        _log(
            "INFO",
            "extraccion_completa",
            settings.run_id,
            rows_extracted=rows_extracted,
            pages=extract_result.pages,
        )

        if rows_extracted == 0 and settings.fail_on_zero_rows:
            raise RuntimeError("No se extrajeron filas desde la fuente")

        if rows_extracted == 0:
            no_data_time = _utc_now()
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
            _log("INFO", "etl_exitoso_sin_datos", settings.run_id)
            return

        enrich_started = _utc_now()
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
        gcs_path = build_gcs_path(settings, settings.run_id)
        gcs_uri = upload_file_to_gcs(
            storage_client,
            bucket_name=settings.gcs_raw_bucket,
            source_path=local_parquet_path,
            destination_path=gcs_path,
        )
        enrich_ended = _utc_now()
        _record_step(
            ops=ops,
            step_name="write_gcs_raw",
            started_at=enrich_started,
            ended_at=enrich_ended,
            status="success",
            message=gcs_uri,
            rows_affected=rows_extracted,
        )
        _log("INFO", "raw_gcs_cargado", settings.run_id, gcs_uri=gcs_uri)

        load_started = _utc_now()
        raw_table_id = ensure_raw_dataset_and_table(bq_client, settings)
        _ = load_raw_from_gcs(
            bq_client,
            gcs_uri=gcs_uri,
            destination_table_id=raw_table_id,
        )
        rows_loaded_raw = rows_extracted
        load_ended = _utc_now()
        _record_step(
            ops=ops,
            step_name="load_bq_raw",
            started_at=load_started,
            ended_at=load_ended,
            status="success",
            message=raw_table_id,
            rows_affected=rows_loaded_raw,
        )
        _log(
            "INFO",
            "raw_bq_cargado",
            settings.run_id,
            table=raw_table_id,
            rows_loaded=rows_loaded_raw,
        )

        if settings.enable_transforms:
            ensure_transform_datasets(bq_client, settings)

            stage_started = _utc_now()
            run_staging_transform(bq_client, settings)
            stage_ended = _utc_now()
            _record_step(
                ops=ops,
                step_name="transform_staging",
                started_at=stage_started,
                ended_at=stage_ended,
                status="success",
                message=f"{settings.project_id}.{settings.staging_dataset}.{settings.staging_table}",
            )

            analytics_started = _utc_now()
            run_analytics_transform(bq_client, settings)
            analytics_ended = _utc_now()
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
        _log("INFO", "etl_exitoso", settings.run_id)

    except Exception as exc:  # noqa: BLE001
        failed_ended_at = _utc_now()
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
        _log("ERROR", "etl_fallido", settings.run_id, error=str(exc))
        raise
    finally:
        if local_parquet_path and os.path.exists(local_parquet_path):
            os.remove(local_parquet_path)


if __name__ == "__main__":
    run()
