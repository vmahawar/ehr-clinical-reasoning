-- Silver: ED triage observations (string values, e.g. acuity levels).
CREATE OR REFRESH MATERIALIZED VIEW clinfit_agent_silver.ed_observations
(
  CONSTRAINT expect_observation_id EXPECT (observation_id IS NOT NULL),
  CONSTRAINT expect_patient_id EXPECT (patient_id IS NOT NULL)
)
COMMENT 'ED observations (string-valued)'
AS SELECT
  id AS observation_id,
  regexp_replace(subject.reference, 'Patient/', '') AS patient_id,
  encounter.reference AS encounter_ref,
  try_element_at(code.coding, 1).display AS observation_type,
  effectiveDateTime AS effective_datetime,
  valueString AS value_string,
  status
FROM clinfit_agent_bronze.mimicobservationed;