CREATE TABLE IF NOT EXISTS `{project}.{staging_dataset}.{staging_table}` (
  run_id STRING,
  ingestion_ts TIMESTAMP,
  source STRING,
  row_hash STRING,
  mandt STRING,
  reservation_number STRING,
  reservation_item STRING,
  material_number STRING,
  plant STRING,
  storage_location STRING,
  batch STRING,
  movement_type STRING,
  requirement_date DATE,
  requirement_qty NUMERIC,
  withdrawn_qty NUMERIC,
  open_qty NUMERIC,
  uom STRING,
  is_deleted BOOL,
  is_final_issue BOOL,
  is_open BOOL,
  updated_at TIMESTAMP
)
PARTITION BY requirement_date
CLUSTER BY plant, material_number, reservation_number
OPTIONS(require_partition_filter = FALSE);

ALTER TABLE `{project}.{staging_dataset}.{staging_table}`
SET OPTIONS (require_partition_filter = FALSE);

MERGE `{project}.{staging_dataset}.{staging_table}` T
USING (
  SELECT
    run_id,
    ingestion_ts,
    source,
    row_hash,
    mandt,
    reservation_number,
    reservation_item,
    material_number,
    plant,
    storage_location,
    batch,
    movement_type,
    requirement_date,
    requirement_qty,
    withdrawn_qty,
    GREATEST(COALESCE(requirement_qty, 0) - COALESCE(withdrawn_qty, 0), 0) AS open_qty,
    uom,
    is_deleted,
    is_final_issue,
    (
      GREATEST(COALESCE(requirement_qty, 0) - COALESCE(withdrawn_qty, 0), 0) > 0
      AND NOT is_deleted
      AND NOT is_final_issue
    ) AS is_open,
    CURRENT_TIMESTAMP() AS updated_at
  FROM (
    SELECT
      _run_id AS run_id,
      _ingestion_ts AS ingestion_ts,
      _source AS source,
      _row_hash AS row_hash,
      TRIM(MANDT) AS mandt,
      TRIM(RSNUM) AS reservation_number,
      TRIM(RSPOS) AS reservation_item,
      TRIM(MATNR) AS material_number,
      TRIM(WERKS) AS plant,
      TRIM(LGORT) AS storage_location,
      TRIM(CHARG) AS batch,
      TRIM(BWART) AS movement_type,
      SAFE.PARSE_DATE('%Y%m%d', TRIM(BDTER)) AS requirement_date,
      SAFE_CAST(TRIM(BDMNG) AS NUMERIC) AS requirement_qty,
      SAFE_CAST(TRIM(ENMNG) AS NUMERIC) AS withdrawn_qty,
      TRIM(MEINS) AS uom,
      UPPER(TRIM(XLOEK)) = 'X' AS is_deleted,
      UPPER(TRIM(KZEAR)) = 'X' AS is_final_issue,
      ROW_NUMBER() OVER (
        PARTITION BY TRIM(MANDT), TRIM(RSNUM), TRIM(RSPOS)
        ORDER BY _ingestion_ts DESC, _row_hash DESC
      ) AS rn
    FROM `{project}.{raw_dataset}.{raw_table}`
    WHERE _run_id = @run_id
  ) src
  WHERE rn = 1
) S
ON
  T.mandt = S.mandt
  AND T.reservation_number = S.reservation_number
  AND T.reservation_item = S.reservation_item
WHEN MATCHED THEN
  UPDATE SET
    run_id = S.run_id,
    ingestion_ts = S.ingestion_ts,
    source = S.source,
    row_hash = S.row_hash,
    material_number = S.material_number,
    plant = S.plant,
    storage_location = S.storage_location,
    batch = S.batch,
    movement_type = S.movement_type,
    requirement_date = S.requirement_date,
    requirement_qty = S.requirement_qty,
    withdrawn_qty = S.withdrawn_qty,
    open_qty = S.open_qty,
    uom = S.uom,
    is_deleted = S.is_deleted,
    is_final_issue = S.is_final_issue,
    is_open = S.is_open,
    updated_at = S.updated_at
WHEN NOT MATCHED THEN
  INSERT (
    run_id,
    ingestion_ts,
    source,
    row_hash,
    mandt,
    reservation_number,
    reservation_item,
    material_number,
    plant,
    storage_location,
    batch,
    movement_type,
    requirement_date,
    requirement_qty,
    withdrawn_qty,
    open_qty,
    uom,
    is_deleted,
    is_final_issue,
    is_open,
    updated_at
  )
  VALUES (
    S.run_id,
    S.ingestion_ts,
    S.source,
    S.row_hash,
    S.mandt,
    S.reservation_number,
    S.reservation_item,
    S.material_number,
    S.plant,
    S.storage_location,
    S.batch,
    S.movement_type,
    S.requirement_date,
    S.requirement_qty,
    S.withdrawn_qty,
    S.open_qty,
    S.uom,
    S.is_deleted,
    S.is_final_issue,
    S.is_open,
    S.updated_at
  );
