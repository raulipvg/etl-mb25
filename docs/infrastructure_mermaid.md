# Diagrama de Infraestructura ETL MB25

```mermaid
flowchart LR
    subgraph SAPCOM["<b>COMUNICACION CON SAP</b>"]
        SAPCFG["<b>PARAMETROS Y FILTROS</b><br/>fechas, centros, materiales"]
        SAPAUTH["<b>AUTENTICACION</b><br/>header X-Mock-Token"]
        SAP["<b>API SAP MOCK</b><br/>/rfc/Z_MB25_EXTRACT"]
        SAPCFG --> SAP
        SAPAUTH --> SAP
    end

    subgraph GCP["<b>SERVICIOS GCP</b>"]
        T["<b>DISPARADOR</b><br/>Cloud Scheduler / Manual"]
        R["<b>CLOUD RUN JOB - PYTHON</b><br/>Ejecucion del ETL MB25"]
        TMP["<b>PARQUET TEMPORAL</b><br/>/tmp"]
        GCS["<b>BUCKET GCS</b><br/>mb25/raw/extract_date=.../run_id=.../mb25.parquet"]
        BQR["<b>BIGQUERY CAPA RAW</b><br/>raw.mb25_reservations_raw"]
        SQL["<b>TRANSFORMACION SQL</b><br/>analytics_transform.sql"]
        BQA["<b>BIGQUERY CAPA ANALYTICS</b><br/>analytics.mb25_open_reservations"]
        OPS["<b>BIGQUERY CAPA OPS</b><br/>ops.etl_runs / ops.etl_steps"]
        LOG["<b>CLOUD LOGGING</b><br/>Logs json"]

        T --> R
        R --> TMP
        TMP --> GCS
        GCS --> BQR
        BQR --> SQL
        SQL --> BQA
        R --> OPS
        R --> LOG
    end

    SAP --> R

    classDef sap fill:#f57c00,stroke:#e65100,color:#ffffff,stroke-width:2px;
    classDef scheduler fill:#8e24aa,stroke:#4a148c,color:#ffffff,stroke-width:2px;
    classDef run fill:#ef5350,stroke:#b71c1c,color:#ffffff,stroke-width:2px;
    classDef storage fill:#43a047,stroke:#1b5e20,color:#ffffff,stroke-width:2px;
    classDef bq fill:#1e88e5,stroke:#0d47a1,color:#ffffff,stroke-width:2px;
    classDef logging fill:#546e7a,stroke:#263238,color:#ffffff,stroke-width:2px;
    classDef local fill:#bdbdbd,stroke:#616161,color:#000000,stroke-width:1px;

    class SAP,SAPCFG,SAPAUTH sap;
    class T scheduler;
    class R run;
    class TMP local;
    class GCS storage;
    class BQR,SQL,BQA,OPS bq;
    class LOG logging;
```
