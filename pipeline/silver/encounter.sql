-- Silver: encounters across General / ED / ICU care settings
-- (union of inpatient, ED, and ICU encounter resources).
CREATE OR REFRESH MATERIALIZED VIEW clinfit_agent_silver.encounter
(
  CONSTRAINT expect_encounter_id EXPECT (encounter_id IS NOT NULL),
  CONSTRAINT expect_patient_id EXPECT (patient_id IS NOT NULL),
  CONSTRAINT expect_care_setting EXPECT (care_setting IN ('General', 'ED', 'ICU'))
)
COMMENT 'Flattened encounters with care_setting (General/ED/ICU)'
AS SELECT
  id AS encounter_id,
  regexp_replace(subject.reference, 'Patient/', '') AS patient_id,
  'General' AS care_setting,
  class.display AS encounter_class,
  period.start AS period_start,
  period.end AS period_end,
  try_element_at(priority.coding, 1).display AS priority,
  try_element_at(serviceType.coding, 1).code AS service_type,
  status
FROM clinfit_agent_bronze.mimicencounter
UNION ALL
SELECT
  id AS encounter_id,
  regexp_replace(subject.reference, 'Patient/', '') AS patient_id,
  'ED' AS care_setting,
  class.display AS encounter_class,
  period.start AS period_start,
  period.end AS period_end,
  CAST(NULL AS STRING) AS priority,
  CAST(NULL AS STRING) AS service_type,
  status
FROM clinfit_agent_bronze.mimicencountered
UNION ALL
SELECT
  id AS encounter_id,
  regexp_replace(subject.reference, 'Patient/', '') AS patient_id,
  'ICU' AS care_setting,
  class.code AS encounter_class,
  period.start AS period_start,
  period.end AS period_end,
  CAST(NULL AS STRING) AS priority,
  CAST(NULL AS STRING) AS service_type,
  status
FROM clinfit_agent_bronze.mimicencountericu;