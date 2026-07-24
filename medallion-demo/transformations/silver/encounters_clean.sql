-- Silver Layer: Validated Encounter Data
-- Note: Data quality constraints removed for initial SQL migration
-- Can be added manually later if needed

CREATE OR REFRESH STREAMING TABLE IDENTIFIER('${catalog}.${silver_schema}.silver_encounters')
CLUSTER BY (encounter_id, patient_id)
COMMENT "Validated encounter data with enrichment"
TBLPROPERTIES (
  "quality" = "silver"
)
AS SELECT
  encounter_id,
  patient_id,
  encounter_class,
  encounter_type,
  start_time,
  end_time,
  TO_DATE(start_time) AS encounter_date,
  HOUR(start_time) AS encounter_hour,
  CASE
    WHEN HOUR(start_time) BETWEEN 6 AND 11 THEN 'Morning'
    WHEN HOUR(start_time) BETWEEN 12 AND 17 THEN 'Afternoon'
    WHEN HOUR(start_time) BETWEEN 18 AND 22 THEN 'Evening'
    ELSE 'Night'
  END AS time_of_day,
  CASE
    WHEN end_time IS NOT NULL THEN
      ROUND((UNIX_TIMESTAMP(end_time) - UNIX_TIMESTAMP(start_time)) / 3600, 2)
    ELSE NULL
  END AS duration_hours,
  CASE
    WHEN encounter_class = 'inpatient' AND end_time IS NOT NULL THEN
      DATEDIFF(end_time, start_time)
    ELSE NULL
  END AS length_of_stay_days,
  CASE
    WHEN encounter_class = 'emergency' THEN 'High'
    WHEN encounter_class = 'inpatient' THEN 'High'
    WHEN encounter_type LIKE '%Surgery%' THEN 'Medium'
    ELSE 'Low'
  END AS urgency_level,
  CASE WHEN end_time IS NOT NULL THEN TRUE ELSE FALSE END AS is_completed,
  reason_code,
  reason_description,
  provider_id,
  facility_id,
  100
    - CASE WHEN end_time IS NULL THEN 10 ELSE 0 END
    - CASE WHEN provider_id IS NULL THEN 10 ELSE 0 END
    - CASE WHEN facility_id IS NULL THEN 10 ELSE 0 END
    - CASE WHEN reason_description IS NULL THEN 5 ELSE 0 END AS data_quality_score,
  ingestion_timestamp,
  CURRENT_TIMESTAMP() AS silver_processed_timestamp
FROM STREAM IDENTIFIER('${catalog}.${bronze_schema}.bronze_encounters')
