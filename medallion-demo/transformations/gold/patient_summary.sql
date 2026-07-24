-- Gold Layer: Patient Summary Analytics
--
-- Business-level patient aggregates for analytics and reporting.
-- Provides 360-degree view of patient healthcare interactions.
--
-- Business Metrics:
-- - Total encounters per patient (utilization)
-- - Chronic condition indicators
-- - Medication adherence flags
-- - Data quality scores
-- - Last activity date (engagement tracking)
--
-- Use Cases:
-- - Population health dashboards
-- - Patient risk stratification
-- - Care gap analysis
-- - Quality reporting

CREATE OR REFRESH MATERIALIZED VIEW gold_patient_summary
CLUSTER BY (age_group, state)
COMMENT "Patient-level summary metrics for analytics and reporting"
TBLPROPERTIES (
  "quality" = "gold",
  "purpose" = "analytics"
)
AS
WITH
-- Aggregate encounter metrics per patient
encounter_metrics AS (
  SELECT
    patient_id,
    COUNT(encounter_id) AS total_encounters,
    COUNT(CASE WHEN encounter_class = 'emergency' THEN 1 END) AS emergency_visits,
    COUNT(CASE WHEN encounter_class = 'inpatient' THEN 1 END) AS inpatient_admissions,
    COUNT(CASE WHEN encounter_class = 'ambulatory' THEN 1 END) AS ambulatory_visits,
    SUM(duration_hours) AS total_care_hours,
    MAX(start_time) AS last_encounter_date
  FROM IDENTIFIER('${catalog}.${silver_schema}.silver_encounters')
  GROUP BY patient_id
),

-- Aggregate observation metrics (health vitals tracking)
observation_metrics AS (
  SELECT
    patient_id,
    COUNT(observation_id) AS total_observations,
    COUNT(CASE WHEN is_critical = TRUE THEN 1 END) AS critical_observations_count,
    COUNT(CASE WHEN abnormal_flag != 'NORMAL' THEN 1 END) AS abnormal_observations_count,
    MAX(observation_date) AS last_observation_date
  FROM IDENTIFIER('${catalog}.${silver_schema}.silver_observations')
  GROUP BY patient_id
),

-- Aggregate medication metrics (adherence indicators)
medication_metrics AS (
  SELECT
    patient_id,
    COUNT(medication_id) AS total_medications,
    COUNT(CASE WHEN status = 'active' THEN 1 END) AS active_medications_count,
    COUNT(CASE WHEN medication_type = 'Chronic' THEN 1 END) AS chronic_medications_count,
    COUNT(CASE WHEN potential_non_adherence = TRUE THEN 1 END) AS non_adherence_flags,
    COUNT(CASE WHEN is_high_priority = TRUE THEN 1 END) AS high_priority_medications_count,
    MAX(start_date) AS last_medication_date
  FROM IDENTIFIER('${catalog}.${silver_schema}.silver_medications')
  GROUP BY patient_id
)

-- Join all metrics with patient demographics
SELECT
  p.patient_id,
  p.first_name,
  p.last_name,
  p.age_years,
  p.age_group,
  p.gender,
  p.race,
  p.city,
  p.state,
  p.zip,
  
  -- Calculate overall patient activity metrics
  COALESCE(e.total_encounters, 0) + 
    COALESCE(o.total_observations, 0) + 
    COALESCE(m.total_medications, 0) AS total_healthcare_interactions,
  
  -- Encounter metrics
  e.total_encounters,
  e.emergency_visits,
  e.inpatient_admissions,
  e.ambulatory_visits,
  e.total_care_hours,
  
  -- Observation metrics
  o.total_observations,
  o.critical_observations_count,
  o.abnormal_observations_count,
  
  -- Medication metrics
  m.total_medications,
  m.active_medications_count,
  m.chronic_medications_count,
  m.high_priority_medications_count,
  
  -- Flag chronic disease patients (multiple chronic meds or frequent encounters)
  CASE 
    WHEN COALESCE(m.chronic_medications_count, 0) >= 2 
      OR COALESCE(e.total_encounters, 0) >= 10 
    THEN TRUE 
    ELSE FALSE 
  END AS has_chronic_conditions,
  
  -- Risk stratification based on critical observations and emergency visits
  CASE
    WHEN COALESCE(o.critical_observations_count, 0) > 0 
      OR COALESCE(e.emergency_visits, 0) >= 2 
    THEN 'High'
    WHEN COALESCE(m.chronic_medications_count, 0) >= 2 
      OR COALESCE(e.inpatient_admissions, 0) > 0 
    THEN 'Medium'
    ELSE 'Low'
  END AS risk_level,
  
  -- Flag potential medication adherence issues
  CASE 
    WHEN COALESCE(m.non_adherence_flags, 0) > 0 
    THEN TRUE 
    ELSE FALSE 
  END AS has_adherence_concerns,
  
  m.non_adherence_flags,
  
  -- Determine last activity date across all interactions
  GREATEST(
    COALESCE(e.last_encounter_date, CAST('1900-01-01' AS TIMESTAMP)),
    COALESCE(o.last_observation_date, CAST('1900-01-01' AS TIMESTAMP)),
    COALESCE(CAST(m.last_medication_date AS TIMESTAMP), CAST('1900-01-01' AS TIMESTAMP))
  ) AS last_activity_date,
  
  -- Calculate days since last activity (engagement metric)
  DATEDIFF(
    CURRENT_DATE(),
    CAST(
      GREATEST(
        COALESCE(e.last_encounter_date, CAST('1900-01-01' AS TIMESTAMP)),
        COALESCE(o.last_observation_date, CAST('1900-01-01' AS TIMESTAMP)),
        COALESCE(CAST(m.last_medication_date AS TIMESTAMP), CAST('1900-01-01' AS TIMESTAMP))
      ) AS DATE
    )
  ) AS days_since_last_activity,
  
  p.data_quality_score,
  CURRENT_TIMESTAMP() AS summary_generated_at
  
FROM IDENTIFIER('${catalog}.${silver_schema}.silver_patients') p
LEFT JOIN encounter_metrics e ON p.patient_id = e.patient_id
LEFT JOIN observation_metrics o ON p.patient_id = o.patient_id
LEFT JOIN medication_metrics m ON p.patient_id = m.patient_id
