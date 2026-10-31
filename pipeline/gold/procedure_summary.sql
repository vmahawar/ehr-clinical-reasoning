-- Gold: procedure counts per patient (named procedures only).
CREATE OR REFRESH MATERIALIZED VIEW clinfit_agent_gold.procedure_summary
(
  CONSTRAINT expect_patient_id EXPECT (patient_id IS NOT NULL),
  CONSTRAINT expect_positive_procedures EXPECT (procedure_count > 0)
)
COMMENT 'Procedure counts per patient and care setting'
AS SELECT
  patient_id,
  procedure_code,
  procedure_name,
  care_setting,
  COUNT(*) AS procedure_count
FROM clinfit_agent_silver.procedure
WHERE procedure_name IS NOT NULL
GROUP BY patient_id, procedure_code, procedure_name, care_setting;