-- Silver Layer: Validated Patient Data
-- Note: Data quality constraints removed for initial SQL migration

CREATE OR REFRESH STREAMING TABLE IDENTIFIER('${catalog}.${silver_schema}.silver_patients')
CLUSTER BY (patient_id)
COMMENT "Validated patient demographic data"
TBLPROPERTIES (
  "quality" = "silver"
)
AS
SELECT
  patient_id,
  TRIM(INITCAP(first_name)) AS first_name,
  TRIM(INITCAP(last_name)) AS last_name,
  birthdate,
  
  -- Calculate age
  FLOOR(DATEDIFF(CURRENT_DATE(), birthdate) / 365.25) AS age_years,
  
  -- Age group classification
  CASE
    WHEN FLOOR(DATEDIFF(CURRENT_DATE(), birthdate) / 365.25) < 18 THEN 'Pediatric (0-17)'
    WHEN FLOOR(DATEDIFF(CURRENT_DATE(), birthdate) / 365.25) < 35 THEN 'Young Adult (18-34)'
    WHEN FLOOR(DATEDIFF(CURRENT_DATE(), birthdate) / 365.25) < 50 THEN 'Adult (35-49)'
    WHEN FLOOR(DATEDIFF(CURRENT_DATE(), birthdate) / 365.25) < 65 THEN 'Middle Age (50-64)'
    ELSE 'Senior (65+)'
  END AS age_group,
  
  gender,
  race,
  TRIM(INITCAP(city)) AS city,
  UPPER(TRIM(state)) AS state,
  LPAD(REGEXP_REPLACE(zip, '[^0-9]', ''), 5, '0') AS zip,
  
  -- Data quality score
  100
    - CASE WHEN first_name IS NULL THEN 10 ELSE 0 END
    - CASE WHEN last_name IS NULL THEN 10 ELSE 0 END
    - CASE WHEN city IS NULL THEN 5 ELSE 0 END
    - CASE WHEN race IS NULL THEN 5 ELSE 0 END AS data_quality_score,
  
  ingestion_timestamp,
  CURRENT_TIMESTAMP() AS silver_processed_timestamp
  
FROM STREAM IDENTIFIER('${catalog}.${bronze_schema}.bronze_patients')
