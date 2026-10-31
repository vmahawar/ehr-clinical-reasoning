-- Gold: one row per patient with headline clinical counts
-- (joins encounter, condition, medication, and procedure aggregates).
CREATE OR REFRESH MATERIALIZED VIEW clinfit_agent_gold.patient_overview
(
  CONSTRAINT expect_patient_id EXPECT (patient_id IS NOT NULL),
  CONSTRAINT expect_non_negative_counts EXPECT (
    encounter_count >= 0 AND condition_count >= 0
    AND medication_count >= 0 AND procedure_count >= 0
  )
)
COMMENT 'Per-patient headline overview (demographics + activity counts)'
AS SELECT
  p.patient_id,
  p.gender,
  p.birth_date,
  p.mimic_id,
  p.marital_status,
  p.race,
  p.ethnicity,
  p.last_name,
  COALESCE(e.encounter_count, 0) AS encounter_count,
  e.first_encounter_date,
  e.last_encounter_date,
  COALESCE(c.condition_count, 0) AS condition_count,
  COALESCE(m.medication_count, 0) AS medication_count,
  COALESCE(pr.procedure_count, 0) AS procedure_count
FROM clinfit_agent_silver.patient p
LEFT JOIN (
  SELECT patient_id, COUNT(*) AS encounter_count,
         MIN(period_start) AS first_encounter_date,
         MAX(period_end) AS last_encounter_date
  FROM clinfit_agent_silver.encounter
  GROUP BY patient_id
) e ON p.patient_id = e.patient_id
LEFT JOIN (
  SELECT patient_id, COUNT(*) AS condition_count
  FROM clinfit_agent_silver.condition
  GROUP BY patient_id
) c ON p.patient_id = c.patient_id
LEFT JOIN (
  SELECT patient_id, COUNT(*) AS medication_count
  FROM clinfit_agent_silver.medication
  GROUP BY patient_id
) m ON p.patient_id = m.patient_id
LEFT JOIN (
  SELECT patient_id, COUNT(*) AS procedure_count
  FROM clinfit_agent_silver.procedure
  GROUP BY patient_id
) pr ON p.patient_id = pr.patient_id;