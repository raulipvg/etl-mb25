# Diccionario de campos BigQuery MB25

## 1) Tabla `mb25_open_reservations_raw`

En el proyecto, la tabla raw se crea con nombre configurable `BQ_RAW_TABLE` (default: `mb25_reservations_raw`).
Si en tu entorno la nombraste `mb25_open_reservations_raw`, los campos son equivalentes.

Campos (schema raw):

| Campo | Tipo BQ | Definicion |
|---|---|---|
| `MANDT` | `STRING` | Mandante SAP (cliente/logical client). |
| `RSNUM` | `STRING` | Numero de reserva SAP. |
| `RSPOS` | `STRING` | Posicion (item) dentro de la reserva. |
| `MATNR` | `STRING` | Codigo de material. |
| `WERKS` | `STRING` | Centro/planta. |
| `LGORT` | `STRING` | Almacen (storage location). |
| `CHARG` | `STRING` | Lote del material. |
| `BWART` | `STRING` | Tipo de movimiento. |
| `BDTER` | `STRING` | Fecha de necesidad (formato SAP, usualmente `YYYYMMDD`). |
| `BDMNG` | `STRING` | Cantidad requerida. |
| `ENMNG` | `STRING` | Cantidad retirada/consumida. |
| `MEINS` | `STRING` | Unidad de medida base. |
| `XLOEK` | `STRING` | Indicador de borrado logico (`X`/vacio). |
| `KZEAR` | `STRING` | Indicador de retiro final/cierre (`X`/vacio). |
| `_run_id` | `STRING` | Identificador de corrida ETL. |
| `_ingestion_ts` | `TIMESTAMP` | Timestamp UTC de ingestion en raw. |
| `_source` | `STRING` | Fuente de extraccion (URL/base origen). |
| `_row_hash` | `STRING` | Hash SHA-256 de la fila normalizada para trazabilidad/deduplicacion logica. |

Notas operativas raw:

- Particion por dia en `_ingestion_ts`.
- Clustering por `WERKS`, `MATNR`, `RSNUM`.
- Carga `WRITE_APPEND` (historico append-only).

## 2) Tabla `mb25_open_reservations`

Tabla analitica derivada desde raw con estado vigente de reservas abiertas agregadas.

Campos (salida de `analytics_transform.sql`):

| Campo | Tipo BQ (esperado) | Definicion |
|---|---|---|
| `requirement_date` | `DATE` | Fecha de necesidad parseada desde `BDTER`. |
| `plant` | `STRING` | Centro/planta (derivado de `WERKS`). |
| `storage_location` | `STRING` | Almacen (derivado de `LGORT`). |
| `material_number` | `STRING` | Material (derivado de `MATNR`). |
| `movement_type` | `STRING` | Tipo de movimiento (derivado de `BWART`). |
| `reservation_rows` | `INT64` | Cantidad de lineas de reserva agregadas en el grupo. |
| `total_requirement_qty` | `NUMERIC` | Suma de cantidad requerida (`BDMNG`) convertida a numerico. |
| `total_withdrawn_qty` | `NUMERIC` | Suma de cantidad retirada (`ENMNG`) convertida a numerico. |
| `total_open_qty` | `NUMERIC` | Suma de cantidad abierta `max(requirement - withdrawn, 0)`. |
| `refreshed_at` | `TIMESTAMP` | Timestamp de reconstruccion de la tabla analytics. |

Reglas de negocio aplicadas para `mb25_open_reservations`:

- Se toma el ultimo estado por clave (`MANDT`, `RSNUM`, `RSPOS`) usando `ROW_NUMBER` por `_ingestion_ts` descendente.
- Se consideran solo reservas abiertas: `open_qty > 0`, no borradas (`XLOEK != 'X'`) y no cerradas (`KZEAR != 'X'`).
- Se excluyen filas con `requirement_date` nula.
