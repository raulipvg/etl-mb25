# Arquitectura ETL MB25

## 1) Objetivo y alcance

Este servicio ejecuta un ETL de reservas MB25 con enfoque de produccion:

- extrae datos desde un endpoint SAP mock,
- persiste historico en BigQuery `raw`,
- construye una tabla `analytics` derivada,
- registra estado operativo en tablas `ops`.

Diseno actual:

- no usa capa `staging`,
- transforma directo `raw -> analytics`,
- mantiene trazabilidad por `run_id` y pasos.

## 2) Flujo end-to-end

1. `extract`: obtiene paginas de SAP (`/rfc/Z_MB25_EXTRACT`) con reintentos.
2. `enrich`: normaliza campos, agrega metadatos (`_run_id`, `_ingestion_ts`, `_source`) y hash (`_row_hash`).
3. `serialize`: escribe Parquet local temporal.
4. `load-to-gcs`: sube Parquet a GCS bajo ruta particionada por fecha y `run_id`.
5. `load-to-raw`: hace `WRITE_APPEND` en BigQuery `raw` desde GCS.
6. `transform-analytics`: reconstruye `analytics` directo desde `raw` usando estado vigente por clave de negocio.
7. `ops-complete`: marca corrida en `ops.etl_runs` y registra pasos en `ops.etl_steps`.

Flujo logico:

```text
SAP mock API
   |
   v
extract -> enrich -> parquet local -> GCS (raw files)
                                      |
                                      v
                              BigQuery raw (historico)
                                      |
                                      v
                         transform SQL (estado vigente)
                                      |
                                      v
                              BigQuery analytics

Paralelo: ops.etl_runs + ops.etl_steps + logs JSON
```

## 3) Estructura de carpetas y responsabilidades

```text
app/
  main.py                          # Wrapper de compatibilidad
  entrypoints/
    mb25_job.py                    # Punto de entrada principal
  core/
    settings.py                    # Configuracion por variables de entorno
    logger.py                      # Log estructurado JSON y reloj UTC
  adapters/
    sap/
      client.py                    # Cliente HTTP de extraccion SAP mock
    gcp/
      storage.py                   # Subida a GCS y armado de path
      raw_repository.py            # Creacion/carga de tabla raw
      ops_repository.py            # Tablas ops y escritura de estado/pasos
  pipelines/
    mb25/
      pipeline.py                  # Orquestacion del flujo completo
      steps/
        extract.py                 # Paso extract
        enrich.py                  # Paso enrich + parquet local
        write_raw_gcs.py           # Paso carga a GCS
        load_raw_bq.py             # Paso carga a BigQuery raw
        transform_analytics.py     # Paso SQL de analytics
      sql/
        analytics_transform.sql    # Transformacion raw -> analytics
```

Principio aplicado: separacion por capas (entrypoint/core/adapters/pipeline) para facilitar lectura, cambios aislados y extension a nuevos pipelines.

## 4) Componentes clave

### `entrypoints`

- `app/entrypoints/mb25_job.py` crea `Settings` y dispara `run_pipeline`.
- `app/main.py` mantiene compatibilidad para `python -m app.main`.

### `core`

- `settings.py`: concentra defaults, parsing de booleanos/enteros/listas y contrato de configuracion.
- `logger.py`: genera logs JSON uniformes con `timestamp`, `level`, `event`, `run_id`.

### `adapters`

- SAP adapter (`sap/client.py`): encapsula HTTP y politica de retry para errores transitorios (500, 502, 503, 504).
- GCP adapters:
  - `storage.py`: ruta GCS y upload de archivos.
  - `raw_repository.py`: crea dataset/tabla raw y ejecuta carga Parquet.
  - `ops_repository.py`: crea objetos de ops, marca inicio/fin y registra pasos.

### `pipeline`

- `pipeline.py` contiene la orquestacion y manejo centralizado de errores.
- cada paso reporta estado en `ops.etl_steps`.
- en error: registra `etl_failure`, actualiza `ops.etl_runs` y relanza excepcion.
- siempre limpia archivo temporal Parquet en bloque `finally`.

## 5) Modelo de datos

### 5.1 Capa raw

Tabla esperada: `{project}.{raw_dataset}.{raw_table}`.

Caracteristicas:

- tipo: historico append-only,
- particion: `_ingestion_ts` por dia,
- clustering: `WERKS`, `MATNR`, `RSNUM`,
- contiene campos originales SAP y metadatos tecnicos.

Metadatos tecnicos agregados:

- `_run_id`: identifica corrida,
- `_ingestion_ts`: timestamp UTC de ingestion,
- `_source`: origen declarado,
- `_row_hash`: hash SHA-256 por fila normalizada.

### 5.2 Capa analytics

Tabla: `{project}.{analytics_dataset}.{analytics_table}`.

Caracteristicas:

- recreacion completa (`CREATE OR REPLACE`) en cada corrida,
- particion: `requirement_date`,
- clustering: `plant`, `material_number`,
- objetivo: metricas agregadas de reservas abiertas.

Logica de negocio principal:

1. toma el ultimo registro global por clave (`MANDT`, `RSNUM`, `RSPOS`) usando `ROW_NUMBER`.
2. normaliza y castea campos (`SAFE.PARSE_DATE`, `SAFE_CAST`).
3. calcula `open_qty = max(requirement_qty - withdrawn_qty, 0)`.
4. filtra solo abiertas: `open_qty > 0`, no borradas (`XLOEK != X`), no final issue (`KZEAR != X`), fecha valida.
5. agrega por `requirement_date`, `plant`, `storage_location`, `material_number`, `movement_type`.

## 6) Observabilidad y operacion

Tablas operativas en BigQuery:

- `ops.etl_runs`: estado global de corrida (`running/success/failed`), duracion, conteos, URI GCS, errores.
- `ops.etl_steps`: granularidad por paso (`extract_sap_mock`, `write_gcs_raw`, `load_bq_raw`, `transform_analytics`, etc).

Logs de aplicacion:

- formato JSON por stdout,
- cada evento incluye `run_id`,
- apto para centralizacion en Cloud Logging.

## 7) Configuracion por entorno

Variables principales (ver `env.example`):

- GCP base: `GCP_PROJECT_ID`, `GCP_REGION`.
- SAP: `SAP_MOCK_BASE_URL`, `SAP_MOCK_TOKEN`, rango de fechas, filtros, timeouts y retries.
- Raw: `GCS_RAW_BUCKET`, `GCS_RAW_PREFIX`, `BQ_RAW_DATASET`, `BQ_RAW_TABLE`.
- Analytics: `BQ_ANALYTICS_DATASET`, `BQ_ANALYTICS_TABLE`.
- Ops: `BQ_OPS_DATASET`, `BQ_OPS_RUNS_TABLE`, `BQ_OPS_STEPS_TABLE`.
- Control de ejecucion: `ENABLE_TRANSFORMS`, `FAIL_ON_ZERO_ROWS`, `RUN_ID`, `TRIGGER_TYPE`, `RUN_REQUESTED_BY`.

Nota: `staging` fue eliminado del diseno y no debe reaparecer en configuracion nueva.

## 8) Confiabilidad y manejo de errores

- retry exponencial en extraccion SAP para 5xx transitorios.
- limite de paginas con `SAP_MAX_PAGES` para prevenir loops infinitos.
- opcion `FAIL_ON_ZERO_ROWS` para forzar error si no llega data.
- limpieza de temporales garantizada al finalizar corrida.
- actualizacion de `ops` tanto en exito como en fallo.

## 9) Ejecucion

Local:

```bash
python -m app.entrypoints.mb25_job
```

Compatibilidad:

```bash
python -m app.main
```

Docker (entrypoint actual):

```bash
python -m app.entrypoints.mb25_job
```

## 10) Guia de extension

Para agregar otro pipeline (ejemplo MB51):

1. crear `app/pipelines/mb51/` con `pipeline.py`, `steps/`, `sql/`.
2. reutilizar adapters existentes (`sap`, `gcp`) cuando aplique.
3. crear entrypoint dedicado en `app/entrypoints/mb51_job.py`.
4. mantener mismo contrato de logs y ops para consistencia operativa.

Con esto, la base queda legible, mantenible y escalable sin acoplar componentes de negocio e infraestructura.
