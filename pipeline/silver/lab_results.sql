-- Silver: laboratory results from labevents observations (numeric values only).
CREATE OR REFRESH MATERIALIZED VIEW clinfit_agent_silver.lab_results
(
  CONSTRAINT expect_observation_id EXPECT (observation_id IS NOT NULL),
  CONSTRAINT expect_patient_id EXPECT (patient_id IS NOT NULL),
  CONSTRAINT expect_numeric_value EXPECT (value IS NOT NULL)
)
COMMENT 'Numeric lab results with reference ranges from labevents'
AS SELECT
  id AS observation_id,
  regexp_replace(subject.reference, 'Patient/', '') AS patient_id,
  try_element_at(code.coding, 1).display AS lab_test,
  effectiveDateTime AS effective_datetime,
  valueQuantity.value AS value,
  valueQuantity.unit AS unit,
  specimen.reference AS specimen_ref,
  try_element_at(referenceRange, 1).low.value AS reference_low,
  try_element_at(referenceRange, 1).high.value AS reference_high,
  status
FROM clinfit_agent_bronze.mimicobservationlabevents
WHERE valueQuantity.value IS NOT NULL;