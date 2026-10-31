-- Gold: rich per-patient clinical context for the EHR agent's tools
-- (demographics + encounter, condition, medication, procedure, and vital stats).
CREATE OR REFRESH MATERIALIZED VIEW clinfit_agent_gold.clinical_context
(
  CONSTRAINT expect_patient_id EXPECT (patient_id IS NOT NULL)
)
COMMENT 'Per-patient clinical context aggregates for agent tools'
AS WITH encounter_stats AS (
  SELECT patient_id,
    COUNT(*) AS total_encounters,
    SUM(CASE WHEN care_setting = 'General' THEN 1 ELSE 0 END) AS general_encounters,
    SUM(CASE WHEN care_setting = 'ED' THEN 1 ELSE 0 END) AS ed_encounters,
    SUM(CASE WHEN care_setting = 'ICU' THEN 1 ELSE 0 END) AS icu_encounters,
    MIN(period_start) AS first_encounter,
    MAX(period_end) AS last_encounter
  FROM clinfit_agent_silver.encounter
  GROUP BY patient_id
),
condition_stats AS (
  SELECT patient_id,
    COUNT(*) AS total_conditions,
    COUNT(DISTINCT diagnosis) AS distinct_diagnoses
  FROM clinfit_agent_silver.condition
  GROUP BY patient_id
),
medication_stats AS (
  SELECT patient_id,
    COUNT(*) AS total_dispenses,
    COUNT(DISTINCT medication_code) AS distinct_medications
  FROM clinfit_agent_silver.medication
  GROUP BY patient_id
),
procedure_stats AS (
  SELECT patient_id,
    COUNT(*) AS total_procedures,
    COUNT(DISTINCT procedure_code) AS distinct_procedures
  FROM clinfit_agent_silver.procedure
  GROUP BY patient_id
),
vital_stats AS (
  SELECT patient_id,
    COUNT(*) AS total_vital_observations,
    COUNT(DISTINCT vital_type) AS distinct_vital_types,
    MAX(effective_datetime) AS last_vital_recorded
  FROM clinfit_agent_silver.vital_signs
  GROUP BY patient_id
)
SELECT
  p.patient_id,
  p.gender,
  p.birth_date,
  p.mimic_id,
  p.marital_status,
  p.race,
  p.ethnicity,
  COALESCE(es.total_encounters, 0) AS total_encounters,
  COALESCE(es.general_encounters, 0) AS general_encounters,
  COALESCE(es.ed_encounters, 0) AS ed_encounters,
  COALESCE(es.icu_encounters, 0) AS icu_encounters,
  es.first_encounter,
  es.last_encounter,
  COALESCE(cs.total_conditions, 0) AS total_conditions,
  COALESCE(cs.distinct_diagnoses, 0) AS distinct_diagnoses,
  COALESCE(ms.total_dispenses, 0) AS total_dispenses,
  COALESCE(ms.distinct_medications, 0) AS distinct_medications,
  COALESCE(ps.total_procedures, 0) AS total_procedures,
  COALESCE(ps.distinct_procedures, 0) AS distinct_procedures,
  COALESCE(vs.total_vital_observations, 0) AS total_vital_observations,
  COALESCE(vs.distinct_vital_types, 0) AS distinct_vital_types,
  vs.last_vital_recorded
FROM clinfit_agent_silver.patient p
LEFT JOIN encounter_stats es ON p.patient_id = es.patient_id
LEFT JOIN condition_stats cs ON p.patient_id = cs.patient_id
LEFT JOIN medication_stats ms ON p.patient_id = ms.patient_id
LEFT JOIN procedure_stats ps ON p.patient_id = ps.patient_id
LEFT JOIN vital_stats vs ON p.patient_id = vs.patient_id;