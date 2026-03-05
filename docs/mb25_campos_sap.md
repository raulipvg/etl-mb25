# MB25 en SAP y definicion de campos

## 1) Que es MB25

`MB25` es una transaccion de SAP MM usada para consultar **reservas de materiales**.
Una reserva representa una necesidad planificada de consumo o movimiento de stock.
En este proyecto, el ETL usa esos datos para:

- conservar historico en `raw`,
- calcular estado vigente y metricas en `analytics`,
- monitorear ejecuciones en `ops`.

## 2) Definicion de campos extraidos

> Nota: algunos significados pueden variar levemente segun configuracion SAP de cada cliente (por ejemplo tipos de movimiento y uso de lote).

| Campo | Definicion funcional | Tipo esperado (referencial) |
|---|---|---|
| `MANDT` | Mandante (cliente SAP). Identifica el entorno logico dentro del sistema SAP. | Texto corto (ej. `100`) |
| `RSNUM` | Numero de reserva. Identificador del documento de reserva. | Numerico/Texto |
| `RSPOS` | Posicion de la reserva. Item dentro del numero de reserva `RSNUM`. | Numerico/Texto |
| `MATNR` | Codigo de material. Identificador maestro del producto o insumo. | Texto |
| `WERKS` | Centro (planta). Ubicacion organizativa donde se requiere o gestiona el material. | Texto corto |
| `LGORT` | Almacen (storage location). Sububicacion dentro del centro `WERKS`. | Texto corto |
| `CHARG` | Lote (batch) del material, cuando aplica gestion por lote. | Texto |
| `BWART` | Tipo de movimiento de mercancias. Define la naturaleza del movimiento (consumo, traslado, etc.). | Texto corto (3) |
| `BDTER` | Fecha de necesidad para la reserva. Fecha en la que se requiere el material. | Fecha (YYYYMMDD en SAP) |
| `BDMNG` | Cantidad requerida (necesaria) de la posicion de reserva. | Decimal |
| `ENMNG` | Cantidad retirada/consumida contra la reserva. | Decimal |
| `MEINS` | Unidad de medida base de la cantidad (ej. `EA`, `KG`). | Texto corto |
| `XLOEK` | Indicador de borrado de la posicion/documento. `X` normalmente indica eliminado/logicamente borrado. | Flag (`X`/vacio) |
| `KZEAR` | Indicador de retiro final (final issue). `X` normalmente indica que la reserva ya fue cerrada/completada. | Flag (`X`/vacio) |

## 3) Uso de estos campos en analytics (resumen)

En la logica de transformacion del proyecto:

- se identifica el ultimo estado por clave de negocio (`MANDT`, `RSNUM`, `RSPOS`),
- se calcula `open_qty = max(BDMNG - ENMNG, 0)`,
- se consideran reservas abiertas cuando no estan borradas (`XLOEK != X`) ni cerradas (`KZEAR != X`) y `open_qty > 0`.
