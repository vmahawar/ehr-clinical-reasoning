-- Gold: diagnosis occurrence counts per patient (named diagnoses only).
CREATE OR REFRESH MATERIALIZED VIEW clinfit_agent_gold.condition_summary
(
  CONSTRAINT expect_patient_id EXPECT (patient_id IS NOT NULL),
  CONSTRAINT expect_positive_occurrences EXPECT (occurrence_count > 0)
)
COMMENT 'Diagnosis occurrence counts per patient and care setting'
AS SELECT
  patient_id,
  diagnosis,
  icd10_code,
  care_setting,
  COUNT(*) AS occurrence_count
FROM clinfit_agent_silver.condition
WHERE diagnosis IS NOT NULL
GROUP BY patient_id, diagnosis, icd10_code, care_setting;