-- Silver: ICU chartevents vital signs (numeric values only).
CREATE OR REFRESH MATERIALIZED VIEW clinfit_agent_silver.vital_signs
(
  CONSTRAINT expect_observation_id EXPECT (observation_id IS NOT NULL),
  CONSTRAINT expect_patient_id EXPECT (patient_id IS NOT NULL),
  CONSTRAINT expect_numeric_value EXPECT (value IS NOT NULL)
)
COMMENT 'Numeric vital-sign observations from chartevents'
AS SELECT
  id AS observation_id,
  regexp_replace(subject.reference, 'Patient/', '') AS patient_id,
  encounter.reference AS encounter_ref,
  try_element_at(code.coding, 1).display AS vital_type,
  effectiveDateTime AS effective_datetime,
  valueQuantity.value AS value,
  valueQuantity.unit AS unit,
  status
FROM clinfit_agent_bronze.mimicobservationchartevents
WHERE valueQuantity.value IS NOT NULL;