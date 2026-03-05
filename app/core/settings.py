from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import date, timedelta
from uuid import uuid4

# Hardcoded defaults for Cloud Run Job fallback.
DEFAULT_PROJECT_ID = "camanchaca-489218"
DEFAULT_REGION = "southamerica-west1"
DEFAULT_SAP_MOCK_BASE_URL = "https://sap.runix.cl/"
DEFAULT_GCS_RAW_BUCKET = "test-camanchaca"
DEFAULT_SAP_MOCK_TOKEN = "dev-mock-token"


def _env_bool(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "y", "on"}


def _env_int(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


def _env_csv(name: str) -> list[str] | None:
    value = os.getenv(name, "").strip()
    if not value:
        return None
    return [item.strip() for item in value.split(",") if item.strip()]


def _default_from_date() -> str:
    return (date.today() - timedelta(days=1)).strftime("%Y%m%d")


def _default_to_date() -> str:
    return date.today().strftime("%Y%m%d")


@dataclass(frozen=True)
class Settings:
    project_id: str
    region: str
    sap_mock_base_url: str
    sap_mock_token: str
    sap_from_date: str
    sap_to_date: str
    sap_page_size: int
    sap_werks: list[str] | None
    sap_lgort: list[str] | None
    sap_matnr: list[str] | None
    sap_bwart: list[str] | None
    request_timeout_seconds: int
    request_retry_attempts: int
    request_retry_backoff_seconds: float
    request_retry_max_backoff_seconds: float
    max_pages: int
    enrich_chunk_rows: int
    gcs_raw_bucket: str
    gcs_raw_prefix: str
    raw_dataset: str
    raw_table: str
    analytics_dataset: str
    analytics_table: str
    ops_dataset: str
    ops_runs_table: str
    ops_steps_table: str
    run_id: str
    trigger_type: str
    requested_by: str
    execution_name: str
    enable_transforms: bool
    fail_on_zero_rows: bool
    local_tmp_dir: str

    @staticmethod
    def from_env() -> "Settings":
        project_id = os.getenv("GCP_PROJECT_ID") or os.getenv(
            "GOOGLE_CLOUD_PROJECT", DEFAULT_PROJECT_ID
        )
        sap_mock_base_url = os.getenv(
            "SAP_MOCK_BASE_URL", DEFAULT_SAP_MOCK_BASE_URL
        ).rstrip("/")
        gcs_raw_bucket = os.getenv("GCS_RAW_BUCKET", DEFAULT_GCS_RAW_BUCKET)
        sap_page_size = _env_int("SAP_PAGE_SIZE", 500)
        enrich_chunk_rows = _env_int("ENRICH_CHUNK_ROWS", 20000)
        if enrich_chunk_rows < sap_page_size:
            raise ValueError("ENRICH_CHUNK_ROWS must be greater than or equal to SAP_PAGE_SIZE")

        return Settings(
            project_id=project_id,
            region=os.getenv("GCP_REGION", DEFAULT_REGION),
            sap_mock_base_url=sap_mock_base_url,
            sap_mock_token=os.getenv("SAP_MOCK_TOKEN", DEFAULT_SAP_MOCK_TOKEN),
            sap_from_date=os.getenv("SAP_FROM_DATE", _default_from_date()),
            sap_to_date=os.getenv("SAP_TO_DATE", _default_to_date()),
            sap_page_size=sap_page_size,
            sap_werks=_env_csv("SAP_FILTER_WERKS"),
            sap_lgort=_env_csv("SAP_FILTER_LGORT"),
            sap_matnr=_env_csv("SAP_FILTER_MATNR"),
            sap_bwart=_env_csv("SAP_FILTER_BWART"),
            request_timeout_seconds=_env_int("SAP_REQUEST_TIMEOUT_SECONDS", 40),
            request_retry_attempts=max(1, _env_int("SAP_REQUEST_RETRY_ATTEMPTS", 3)),
            request_retry_backoff_seconds=max(
                0.1, float(os.getenv("SAP_REQUEST_RETRY_BACKOFF_SECONDS", "1.0"))
            ),
            request_retry_max_backoff_seconds=max(
                0.1, float(os.getenv("SAP_REQUEST_RETRY_MAX_BACKOFF_SECONDS", "10.0"))
            ),
            max_pages=_env_int("SAP_MAX_PAGES", 3000),
            enrich_chunk_rows=enrich_chunk_rows,
            gcs_raw_bucket=gcs_raw_bucket,
            gcs_raw_prefix=os.getenv("GCS_RAW_PREFIX", "mb25/raw"),
            raw_dataset=os.getenv("BQ_RAW_DATASET", "raw"),
            raw_table=os.getenv("BQ_RAW_TABLE", "mb25_reservations_raw"),
            analytics_dataset=os.getenv("BQ_ANALYTICS_DATASET", "analytics"),
            analytics_table=os.getenv("BQ_ANALYTICS_TABLE", "mb25_open_reservations"),
            ops_dataset=os.getenv("BQ_OPS_DATASET", "ops"),
            ops_runs_table=os.getenv("BQ_OPS_RUNS_TABLE", "etl_runs"),
            ops_steps_table=os.getenv("BQ_OPS_STEPS_TABLE", "etl_steps"),
            run_id=os.getenv("RUN_ID", str(uuid4())),
            trigger_type=os.getenv("TRIGGER_TYPE", "scheduler"),
            requested_by=os.getenv("RUN_REQUESTED_BY", "system"),
            execution_name=os.getenv("CLOUD_RUN_EXECUTION", ""),
            enable_transforms=_env_bool("ENABLE_TRANSFORMS", True),
            fail_on_zero_rows=_env_bool("FAIL_ON_ZERO_ROWS", False),
            local_tmp_dir=os.getenv("LOCAL_TMP_DIR", "/tmp"),
        )
