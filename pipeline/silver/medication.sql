-- Silver: medication dispenses from General and ED settings
-- (MedicationDispense + MedicationDispense ED resources).
CREATE OR REFRESH MATERIALIZED VIEW clinfit_agent_silver.medication
(
  CONSTRAINT expect_medication_id EXPECT (medication_id IS NOT NULL),
  CONSTRAINT expect_patient_id EXPECT (patient_id IS NOT NULL),
  CONSTRAINT expect_care_setting EXPECT (care_setting IN ('General', 'ED'))
)
COMMENT 'Flattened medication dispenses with care_setting'
AS SELECT
  id AS medication_id,
  regexp_replace(subject.reference, 'Patient/', '') AS patient_id,
  'General' AS care_setting,
  try_element_at(medicationCodeableConcept.coding, 1).code AS medication_code,
  CAST(NULL AS STRING) AS medication_text,
  context.reference AS encounter_ref,
  CAST(NULL AS STRING) AS when_handed_over,
  status
FROM clinfit_agent_bronze.mimicmedicationdispense
UNION ALL
SELECT
  id AS medication_id,
  regexp_replace(subject.reference, 'Patient/', '') AS patient_id,
  'ED' AS care_setting,
  try_element_at(medicationCodeableConcept.coding, 1).code AS medication_code,
  medicationCodeableConcept.text AS medication_text,
  context.reference AS encounter_ref,
  whenHandedOver AS when_handed_over,
  status
FROM clinfit_agent_bronze.mimicmedicationdispenseed;