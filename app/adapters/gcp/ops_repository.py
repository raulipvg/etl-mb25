from __future__ import annotations

from datetime import datetime, timezone

from google.cloud import bigquery

from ...core.settings import Settings


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


class OpsRepository:
    def __init__(self, client: bigquery.Client, settings: Settings) -> None:
        self.client = client
        self.settings = settings
        # Tabla de estado global por corrida ETL.
        self.runs_table_id = (
            f"{settings.project_id}.{settings.ops_dataset}.{settings.ops_runs_table}"
        )
        # Tabla de detalle por paso dentro de cada corrida.
        self.steps_table_id = (
            f"{settings.project_id}.{settings.ops_dataset}.{settings.ops_steps_table}"
        )

    def ensure_objects(self) -> None:
        # Crea dataset/tablas de ops si no existen para que el pipeline sea auto-contenido.
        dataset_id = f"{self.settings.project_id}.{self.settings.ops_dataset}"
        dataset = bigquery.Dataset(dataset_id)
        dataset.location = self.settings.region
        self.client.create_dataset(dataset, exists_ok=True)

        runs_schema = [
            bigquery.SchemaField("run_id", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("execution_name", "STRING"),
            bigquery.SchemaField("trigger_type", "STRING"),
            bigquery.SchemaField("requested_by", "STRING"),
            bigquery.SchemaField("status", "STRING"),
            bigquery.SchemaField("started_at", "TIMESTAMP"),
            bigquery.SchemaField("ended_at", "TIMESTAMP"),
            bigquery.SchemaField("duration_sec", "FLOAT"),
            bigquery.SchemaField("rows_extracted", "INT64"),
            bigquery.SchemaField("rows_loaded_raw", "INT64"),
            bigquery.SchemaField("gcs_uri", "STRING"),
            bigquery.SchemaField("error_code", "STRING"),
            bigquery.SchemaField("error_message", "STRING"),
            bigquery.SchemaField("created_at", "TIMESTAMP"),
            bigquery.SchemaField("updated_at", "TIMESTAMP"),
        ]
        runs_table = bigquery.Table(self.runs_table_id, schema=runs_schema)
        self.client.create_table(runs_table, exists_ok=True)

        steps_schema = [
            bigquery.SchemaField("run_id", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("step_name", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("status", "STRING"),
            bigquery.SchemaField("started_at", "TIMESTAMP"),
            bigquery.SchemaField("ended_at", "TIMESTAMP"),
            bigquery.SchemaField("duration_sec", "FLOAT"),
            bigquery.SchemaField("message", "STRING"),
            bigquery.SchemaField("rows_affected", "INT64"),
            bigquery.SchemaField("created_at", "TIMESTAMP"),
        ]
        steps_table = bigquery.Table(self.steps_table_id, schema=steps_schema)
        self.client.create_table(steps_table, exists_ok=True)

    def upsert_run_start(self) -> None:
        # MERGE idempotente: permite reintentos sin duplicar la corrida en runs.
        query = f"""
        MERGE `{self.runs_table_id}` T
        USING (
          SELECT
            @run_id AS run_id,
            @execution_name AS execution_name,
            @trigger_type AS trigger_type,
            @requested_by AS requested_by,
            'running' AS status,
            CURRENT_TIMESTAMP() AS started_at,
            CURRENT_TIMESTAMP() AS updated_at
        ) S
        ON T.run_id = S.run_id
        WHEN MATCHED THEN
          UPDATE SET
            execution_name = S.execution_name,
            trigger_type = S.trigger_type,
            requested_by = S.requested_by,
            status = 'running',
            started_at = COALESCE(T.started_at, S.started_at),
            updated_at = S.updated_at,
            error_code = NULL,
            error_message = NULL
        WHEN NOT MATCHED THEN
          INSERT (
            run_id,
            execution_name,
            trigger_type,
            requested_by,
            status,
            started_at,
            created_at,
            updated_at
          )
          VALUES (
            S.run_id,
            S.execution_name,
            S.trigger_type,
            S.requested_by,
            S.status,
            S.started_at,
            S.started_at,
            S.updated_at
          )
        """
        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("run_id", "STRING", self.settings.run_id),
                bigquery.ScalarQueryParameter(
                    "execution_name", "STRING", self.settings.execution_name
                ),
                bigquery.ScalarQueryParameter(
                    "trigger_type", "STRING", self.settings.trigger_type
                ),
                bigquery.ScalarQueryParameter(
                    "requested_by", "STRING", self.settings.requested_by
                ),
            ]
        )
        self.client.query(query, job_config=job_config).result()

    def complete_run(
        self,
        *,
        status: str,
        rows_extracted: int,
        rows_loaded_raw: int,
        gcs_uri: str,
        error_code: str = "",
        error_message: str = "",
    ) -> None:
        # Cierra la corrida con metricas finales y estado terminal (success/failed).
        query = f"""
        UPDATE `{self.runs_table_id}`
        SET
          status = @status,
          ended_at = CURRENT_TIMESTAMP(),
          duration_sec = TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), started_at, SECOND),
          rows_extracted = @rows_extracted,
          rows_loaded_raw = @rows_loaded_raw,
          gcs_uri = @gcs_uri,
          error_code = @error_code,
          error_message = @error_message,
          updated_at = CURRENT_TIMESTAMP()
        WHERE run_id = @run_id
        """
        self.client.query(
            query,
            job_config=bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("status", "STRING", status),
                    bigquery.ScalarQueryParameter("rows_extracted", "INT64", rows_extracted),
                    bigquery.ScalarQueryParameter(
                        "rows_loaded_raw", "INT64", rows_loaded_raw
                    ),
                    bigquery.ScalarQueryParameter("gcs_uri", "STRING", gcs_uri),
                    bigquery.ScalarQueryParameter("error_code", "STRING", error_code),
                    bigquery.ScalarQueryParameter(
                        # Limita largo para evitar errores de insercion por strings extensos.
                        "error_message", "STRING", error_message[:900]
                    ),
                    bigquery.ScalarQueryParameter("run_id", "STRING", self.settings.run_id),
                ]
            ),
        ).result()

    def log_step(
        self,
        *,
        step_name: str,
        status: str,
        started_at: datetime,
        ended_at: datetime,
        message: str = "",
        rows_affected: int | None = None,
    ) -> None:
        # Registro append-only del resultado de cada paso del pipeline.
        duration = (ended_at - started_at).total_seconds()
        rows = [
            {
                "run_id": self.settings.run_id,
                "step_name": step_name,
                "status": status,
                "started_at": started_at.isoformat(),
                "ended_at": ended_at.isoformat(),
                "duration_sec": duration,
                "message": message[:1000],
                "rows_affected": rows_affected,
                "created_at": _utc_now().isoformat(),
            }
        ]
        errors = self.client.insert_rows_json(self.steps_table_id, rows)
        if errors:
            # Falla fuerte para no perder observabilidad en caso de error de escritura.
            raise RuntimeError(f"Unable to insert step row: {errors}")
