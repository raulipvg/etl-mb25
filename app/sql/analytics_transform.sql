CREATE OR REPLACE TABLE `{project}.{analytics_dataset}.{analytics_table}`
PARTITION BY requirement_date
CLUSTER BY plant, material_number
AS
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
FROM `{project}.{staging_dataset}.{staging_table}`
WHERE is_open
GROUP BY
  requirement_date,
  plant,
  storage_location,
  material_number,
  movement_type;
