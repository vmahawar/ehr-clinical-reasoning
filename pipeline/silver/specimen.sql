-- Silver: collected specimens.
CREATE OR REFRESH MATERIALIZED VIEW clinfit_agent_silver.specimen
(
  CONSTRAINT expect_specimen_id EXPECT (specimen_id IS NOT NULL),
  CONSTRAINT expect_patient_id EXPECT (patient_id IS NOT NULL)
)
COMMENT 'Collected specimens with types and collection times'
AS SELECT
  id AS specimen_id,
  regexp_replace(subject.reference, 'Patient/', '') AS patient_id,
  try_element_at(type.coding, 1).display AS specimen_type,
  collection.collectedDateTime AS collected_datetime
FROM clinfit_agent_bronze.mimicspecimen;