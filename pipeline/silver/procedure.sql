-- Silver: procedures across General / ED / ICU care settings.
CREATE OR REFRESH MATERIALIZED VIEW clinfit_agent_silver.procedure
(
  CONSTRAINT expect_procedure_id EXPECT (procedure_id IS NOT NULL),
  CONSTRAINT expect_patient_id EXPECT (patient_id IS NOT NULL),
  CONSTRAINT expect_care_setting EXPECT (care_setting IN ('General', 'ED', 'ICU'))
)
COMMENT 'Flattened procedures with care_setting'
AS SELECT
  id AS procedure_id,
  regexp_replace(subject.reference, 'Patient/', '') AS patient_id,
  'General' AS care_setting,
  try_element_at(code.coding, 1).code AS procedure_code,
  try_element_at(code.coding, 1).display AS procedure_name,
  performedDateTime AS performed_date,
  encounter.reference AS encounter_ref,
  status
FROM clinfit_agent_bronze.mimicprocedure
UNION ALL
SELECT
  id AS procedure_id,
  regexp_replace(subject.reference, 'Patient/', '') AS patient_id,
  'ED' AS care_setting,
  try_element_at(code.coding, 1).code AS procedure_code,
  try_element_at(code.coding, 1).display AS procedure_name,
  performedDateTime AS performed_date,
  encounter.reference AS encounter_ref,
  status
FROM clinfit_agent_bronze.mimicprocedureed
UNION ALL
SELECT
  id AS procedure_id,
  regexp_replace(subject.reference, 'Patient/', '') AS patient_id,
  'ICU' AS care_setting,
  try_element_at(code.coding, 1).code AS procedure_code,
  try_element_at(code.coding, 1).display AS procedure_name,
  performedPeriod.start AS performed_date,
  encounter.reference AS encounter_ref,
  status
FROM clinfit_agent_bronze.mimicprocedureicu;