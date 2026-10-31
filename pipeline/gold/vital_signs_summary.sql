-- Gold: vital-sign statistics per patient, vital type, and unit.
CREATE OR REFRESH MATERIALIZED VIEW clinfit_agent_gold.vital_signs_summary
(
  CONSTRAINT expect_patient_id EXPECT (patient_id IS NOT NULL)
)
COMMENT 'Vital-sign stats (avg/min/max/last) per patient and vital type'
AS SELECT
  patient_id,
  vital_type,
  unit,
  COUNT(*) AS observation_count,
  ROUND(AVG(value), 1) AS avg_value,
  MIN(value) AS min_value,
  MAX(value) AS max_value,
  MAX(effective_datetime) AS last_recorded
FROM clinfit_agent_silver.vital_signs
GROUP BY patient_id, vital_type, unit;