CREATE OR REPLACE TABLE `{project}.{analytics_dataset}.{analytics_table}`
PARTITION BY requirement_date
CLUSTER BY plant, material_number
AS
WITH latest_raw AS (
  SELECT
    TRIM(MANDT) AS mandt,
    TRIM(RSNUM) AS reservation_number,
    TRIM(RSPOS) AS reservation_item,
    TRIM(MATNR) AS material_number,
    TRIM(WERKS) AS plant,
    TRIM(LGORT) AS storage_location,
    TRIM(BWART) AS movement_type,
    SAFE.PARSE_DATE('%Y%m%d', TRIM(BDTER)) AS requirement_date,
    SAFE_CAST(TRIM(BDMNG) AS NUMERIC) AS requirement_qty,
    SAFE_CAST(TRIM(ENMNG) AS NUMERIC) AS withdrawn_qty,
    UPPER(TRIM(XLOEK)) = 'X' AS is_deleted,
    UPPER(TRIM(KZEAR)) = 'X' AS is_final_issue,
    ROW_NUMBER() OVER (
      PARTITION BY TRIM(MANDT), TRIM(RSNUM), TRIM(RSPOS)
      ORDER BY _ingestion_ts DESC, _row_hash DESC
    ) AS rn
  FROM `{project}.{raw_dataset}.{raw_table}`
),
current_reservations AS (
  SELECT
    requirement_date,
    plant,
    storage_location,
    material_number,
    movement_type,
    COALESCE(requirement_qty, 0) AS requirement_qty,
    COALESCE(withdrawn_qty, 0) AS withdrawn_qty,
    GREATEST(COALESCE(requirement_qty, 0) - COALESCE(withdrawn_qty, 0), 0) AS open_qty,
    is_deleted,
    is_final_issue
  FROM latest_raw
  WHERE rn = 1
)
SELECT
  requirement_date,
  plant,
  storage_location,
  material_number,
  movement_type,
  COUNT(*) AS reservation_rows,
  SUM(requirement_qty) AS total_requirement_qty,
  SUM(withdrawn_qty) AS total_withdrawn_qty,
  SUM(open_qty) AS total_open_qty,
  CURRENT_TIMESTAMP() AS refreshed_at
FROM current_reservations
WHERE
  requirement_date IS NOT NULL
  AND open_qty > 0
  AND NOT is_deleted
  AND NOT is_final_issue
GROUP BY
  requirement_date,
  plant,
  storage_location,
  material_number,
  movement_type;
