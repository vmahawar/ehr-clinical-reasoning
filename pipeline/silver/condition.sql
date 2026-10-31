-- Silver: diagnoses from General and ED condition resources.
CREATE OR REFRESH MATERIALIZED VIEW clinfit_agent_silver.condition
(
  CONSTRAINT expect_condition_id EXPECT (condition_id IS NOT NULL),
  CONSTRAINT expect_patient_id EXPECT (patient_id IS NOT NULL),
  CONSTRAINT expect_care_setting EXPECT (care_setting IN ('General', 'ED'))
)
COMMENT 'Flattened conditions/diagnoses with care_setting'
AS SELECT
  id AS condition_id,
  regexp_replace(subject.reference, 'Patient/', '') AS patient_id,
  encounter.reference AS encounter_ref,
  'General' AS care_setting,
  try_element_at(code.coding, 1).code AS icd10_code,
  try_element_at(code.coding, 1).display AS diagnosis
FROM clinfit_agent_bronze.mimiccondition
UNION ALL
SELECT
  id AS condition_id,
  regexp_replace(subject.reference, 'Patient/', '') AS patient_id,
  encounter.reference AS encounter_ref,
  'ED' AS care_setting,
  try_element_at(code.coding, 1).code AS icd10_code,
  try_element_at(code.coding, 1).display AS diagnosis
FROM clinfit_agent_bronze.mimicconditioned;