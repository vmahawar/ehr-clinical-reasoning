-- Gold: encounter counts by patient, care setting, and encounter class.
CREATE OR REFRESH MATERIALIZED VIEW clinfit_agent_gold.encounter_summary
(
  CONSTRAINT expect_patient_id EXPECT (patient_id IS NOT NULL)
)
COMMENT 'Encounter counts by patient, care setting, and class'
AS SELECT
  patient_id,
  care_setting,
  encounter_class,
  COUNT(*) AS encounter_count,
  MIN(period_start) AS first_encounter,
  MAX(period_end) AS last_encounter
FROM clinfit_agent_silver.encounter
GROUP BY patient_id, care_setting, encounter_class;