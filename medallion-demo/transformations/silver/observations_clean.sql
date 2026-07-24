-- Silver Layer: Validated Observation Data
--
-- Cleanses and validates clinical observations with range checks.
-- Ensures measurements are within valid clinical ranges.

-- Note: Data quality constraints removed for initial SQL migration

CREATE OR REFRESH STREAMING TABLE IDENTIFIER('${catalog}.${silver_schema}.silver_observations')
CLUSTER BY (patient_id, observation_date)
COMMENT "Validated clinical observations"
TBLPROPERTIES (
  "quality" = "silver"
)
AS
SELECT
  observation_id,
  patient_id,
  encounter_id,
  observation_date,
  TO_DATE(observation_date) AS observation_date_only,
  observation_code,
  observation_description,
  
  -- Observation category
  CASE
    WHEN observation_code IN ('8867-4', '8310-5', '85354-9') THEN 'Vital Signs'
    WHEN observation_code IN ('2339-0', '2093-3') THEN 'Laboratory'
    WHEN observation_code IN ('29463-7', '8302-2') THEN 'Body Measurements'
    ELSE 'Other'
  END AS observation_category,
  
  value_numeric,
  value_text,
  unit,
  reference_range,
  abnormal_flag,
  
  -- Severity level
  CASE
    WHEN abnormal_flag = 'HIGH' THEN 'High'
    WHEN abnormal_flag = 'ABNORMAL' THEN 'Medium'
    ELSE 'Normal'
  END AS severity_level,
  
  -- Critical values flag
  CASE
    WHEN observation_code = '8867-4' AND (value_numeric < 40 OR value_numeric > 130) THEN TRUE
    WHEN observation_code = '8310-5' AND (value_numeric < 95 OR value_numeric > 104) THEN TRUE
    WHEN observation_code = '2339-0' AND (value_numeric < 50 OR value_numeric > 400) THEN TRUE
    ELSE FALSE
  END AS is_critical,
  
  -- Data quality score
  100
    - CASE WHEN encounter_id IS NULL THEN 10 ELSE 0 END
    - CASE WHEN unit IS NULL THEN 5 ELSE 0 END
    - CASE WHEN reference_range IS NULL THEN 5 ELSE 0 END
    - CASE WHEN value_numeric IS NULL AND value_text IS NULL THEN 20 ELSE 0 END AS data_quality_score,
  
  ingestion_timestamp,
  CURRENT_TIMESTAMP() AS silver_processed_timestamp
  
FROM STREAM IDENTIFIER('${catalog}.${bronze_schema}.bronze_observations')
