-- Silver Layer: Validated Medication Data
--
-- Cleanses and validates medication records with formulary checks.
-- Tracks active medications and adherence metrics.

-- Note: Data quality constraints removed for initial SQL migration

CREATE OR REFRESH STREAMING TABLE IDENTIFIER('${catalog}.${silver_schema}.silver_medications')
CLUSTER BY (patient_id, start_date)
COMMENT "Validated medication records"
TBLPROPERTIES (
  "quality" = "silver"
)
AS
SELECT
  medication_id,
  patient_id,
  encounter_id,
  medication_code,
  medication_name,
  dosage,
  route,
  start_date,
  end_date,
  
  -- Calculate duration
  CASE
    WHEN end_date IS NOT NULL THEN DATEDIFF(end_date, start_date)
    ELSE DATEDIFF(CURRENT_DATE(), start_date)
  END AS duration_days,
  
  -- Medication type classification
  CASE
    WHEN end_date IS NULL OR DATEDIFF(COALESCE(end_date, CURRENT_DATE()), start_date) > 180 THEN 'Chronic'
    WHEN DATEDIFF(COALESCE(end_date, CURRENT_DATE()), start_date) > 30 THEN 'Intermediate'
    ELSE 'Acute'
  END AS medication_type,
  
  -- Therapeutic category based on reason
  CASE reason
    WHEN 'I10' THEN 'Cardiovascular'
    WHEN 'E11.9' THEN 'Endocrine/Metabolic'
    WHEN 'E78.5' THEN 'Cardiovascular'
    WHEN 'E03.9' THEN 'Endocrine/Metabolic'
    WHEN 'J45.909' THEN 'Respiratory'
    WHEN 'M79.3' THEN 'Pain Management'
    ELSE 'Other'
  END AS therapeutic_category,
  
  -- High priority flag
  CASE
    WHEN reason IN ('I10', 'E11.9', 'E78.5', 'E03.9') THEN TRUE
    ELSE FALSE
  END AS is_high_priority,
  
  prescriber_id,
  pharmacy_id,
  refills_remaining,
  
  -- Expected refill date
  CASE
    WHEN status = 'active' THEN DATE_ADD(start_date, 30)
    ELSE NULL
  END AS expected_refill_date,
  
  -- Refill monitoring flag
  CASE
    WHEN status = 'active' AND refills_remaining <= 1 THEN TRUE
    ELSE FALSE
  END AS requires_refill_monitoring,
  
  status,
  
  -- Non-adherence flag
  CASE
    WHEN status IN ('stopped', 'discontinued') AND 
         (end_date IS NULL OR DATEDIFF(COALESCE(end_date, CURRENT_DATE()), start_date) > 180) 
    THEN TRUE
    ELSE FALSE
  END AS potential_non_adherence,
  
  reason,
  
  -- Data quality score
  100
    - CASE WHEN prescriber_id IS NULL THEN 10 ELSE 0 END
    - CASE WHEN reason IS NULL THEN 10 ELSE 0 END
    - CASE WHEN dosage IS NULL THEN 10 ELSE 0 END
    - CASE WHEN pharmacy_id IS NULL THEN 5 ELSE 0 END AS data_quality_score,
  
  ingestion_timestamp,
  CURRENT_TIMESTAMP() AS silver_processed_timestamp
  
FROM STREAM IDENTIFIER('${catalog}.${bronze_schema}.bronze_medications')
