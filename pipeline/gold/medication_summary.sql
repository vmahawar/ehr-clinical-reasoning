-- Gold: dispense counts per patient and medication (text preferred over code).
CREATE OR REFRESH MATERIALIZED VIEW clinfit_agent_gold.medication_summary
(
  CONSTRAINT expect_patient_id EXPECT (patient_id IS NOT NULL),
  CONSTRAINT expect_positive_dispenses EXPECT (dispense_count > 0)
)
COMMENT 'Medication dispense counts per patient and care setting'
AS SELECT
  patient_id,
  COALESCE(medication_text, medication_code) AS medication_name,
  medication_code,
  care_setting,
  COUNT(*) AS dispense_count
FROM clinfit_agent_silver.medication
GROUP BY patient_id, medication_text, medication_code, care_setting;