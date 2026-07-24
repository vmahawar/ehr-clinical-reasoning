-- Gold Layer: Medication Adherence Metrics
--
-- Patient medication adherence analysis for quality improvement.
-- Tracks chronic disease medication compliance and refill patterns.
--
-- Business Metrics:
-- - Active chronic medications per patient
-- - Medication possession ratio (MPR)
-- - Refill compliance indicators
-- - Therapy discontinuation flags
-- - High-priority medication tracking
--
-- Use Cases:
-- - Care management outreach
-- - Quality measure reporting (HEDIS, Stars)
-- - Pharmacy collaboration
-- - Clinical intervention prioritization

CREATE OR REFRESH MATERIALIZED VIEW gold_medication_adherence
CLUSTER BY (therapeutic_category, patient_id)
COMMENT "Medication adherence metrics for chronic disease management and quality reporting"
TBLPROPERTIES (
  "quality" = "gold",
  "purpose" = "analytics"
)
AS
WITH
-- Calculate medication continuity metrics with window functions
medication_details AS (
  SELECT
    patient_id,
    medication_id,
    medication_code,
    therapeutic_category,
    medication_type,
    status,
    start_date,
    end_date,
    duration_days,
    potential_non_adherence,
    requires_refill_monitoring,
    is_high_priority,
    
    -- Calculate days supply (default 30 if null)
    COALESCE(duration_days, 30) AS days_supply,
    
    -- Get previous end date for gap calculation
    LAG(end_date) OVER (
      PARTITION BY patient_id, medication_code 
      ORDER BY start_date
    ) AS prev_end_date
  FROM IDENTIFIER('${catalog}.${silver_schema}.silver_medications')
),

medication_with_gaps AS (
  SELECT
    *,
    -- Calculate gap between refills
    CASE 
      WHEN prev_end_date IS NOT NULL 
      THEN DATEDIFF(start_date, prev_end_date)
      ELSE 0 
    END AS days_gap,
    
    -- Flag gaps > 7 days as potential non-adherence
    CASE 
      WHEN prev_end_date IS NOT NULL AND DATEDIFF(start_date, prev_end_date) > 7 
      THEN TRUE 
      ELSE FALSE 
    END AS has_refill_gap
  FROM medication_details
),

-- Aggregate adherence metrics per patient and therapeutic category
adherence_by_category AS (
  SELECT
    patient_id,
    therapeutic_category,
    
    -- Volume metrics
    COUNT(medication_id) AS total_prescriptions,
    COUNT(DISTINCT medication_code) AS unique_medications,
    
    -- Status distribution
    COUNT(CASE WHEN status = 'active' THEN 1 END) AS active_prescriptions,
    COUNT(CASE WHEN status = 'completed' THEN 1 END) AS completed_prescriptions,
    COUNT(CASE WHEN status IN ('stopped', 'discontinued') THEN 1 END) AS discontinued_prescriptions,
    
    -- Adherence indicators
    COUNT(CASE WHEN potential_non_adherence = TRUE THEN 1 END) AS non_adherence_events,
    COUNT(CASE WHEN requires_refill_monitoring = TRUE THEN 1 END) AS refill_alerts,
    COUNT(CASE WHEN has_refill_gap = TRUE THEN 1 END) AS refill_gap_count,
    
    -- High priority tracking
    COUNT(CASE WHEN is_high_priority = TRUE THEN 1 END) AS high_priority_medications,
    
    -- Duration metrics
    SUM(days_supply) AS total_days_supply,
    AVG(days_supply) AS avg_days_supply,
    SUM(days_gap) AS total_gap_days,
    
    -- Date tracking
    MIN(start_date) AS first_prescription_date,
    MAX(COALESCE(end_date, start_date)) AS last_prescription_date
    
  FROM medication_with_gaps
  WHERE medication_type = 'Chronic'  -- Focus on chronic medications
  GROUP BY patient_id, therapeutic_category
),

adherence_with_scores AS (
  SELECT
    *,
    
    -- Calculate therapy duration
    DATEDIFF(last_prescription_date, first_prescription_date) AS therapy_duration_days,
    
    -- Medication Possession Ratio (MPR): days supply / therapy duration
    -- MPR >= 80% is generally considered adherent
    CASE 
      WHEN DATEDIFF(last_prescription_date, first_prescription_date) > 0 
      THEN ROUND(
        (total_days_supply * 100.0) / 
        (DATEDIFF(last_prescription_date, first_prescription_date) + total_gap_days),
        2
      )
      ELSE 100.0 
    END AS medication_possession_ratio,
    
    -- Discontinuation rate
    ROUND(
      (discontinued_prescriptions * 100.0) / total_prescriptions,
      2
    ) AS discontinuation_rate
    
  FROM adherence_by_category
),

adherence_classified AS (
  SELECT
    *,
    
    -- Adherence classification
    CASE
      WHEN medication_possession_ratio >= 80 THEN 'Adherent'
      WHEN medication_possession_ratio >= 50 THEN 'Partially Adherent'
      ELSE 'Non-Adherent'
    END AS adherence_level,
    
    -- Risk flags for intervention
    CASE
      WHEN medication_possession_ratio < 80
        OR refill_alerts > 0
        OR discontinuation_rate > 20
      THEN TRUE
      ELSE FALSE
    END AS requires_intervention
    
  FROM adherence_with_scores
)

-- Join with patient demographics for segmentation
SELECT
  a.patient_id,
  p.age_group,
  p.gender,
  p.race,
  p.city,
  p.state,
  a.therapeutic_category,
  a.total_prescriptions,
  a.unique_medications,
  a.active_prescriptions,
  a.completed_prescriptions,
  a.discontinued_prescriptions,
  a.high_priority_medications,
  a.first_prescription_date,
  a.last_prescription_date,
  
  -- Calculate days since last prescription
  DATEDIFF(CURRENT_DATE(), a.last_prescription_date) AS days_since_last_prescription,
  
  a.therapy_duration_days,
  a.total_days_supply,
  a.avg_days_supply,
  a.total_gap_days,
  a.refill_gap_count,
  a.medication_possession_ratio,
  a.discontinuation_rate,
  a.adherence_level,
  a.non_adherence_events,
  a.refill_alerts,
  
  -- Flag patients overdue for refill (>45 days for chronic meds)
  CASE
    WHEN a.active_prescriptions > 0 
      AND DATEDIFF(CURRENT_DATE(), a.last_prescription_date) > 45
    THEN TRUE
    ELSE FALSE
  END AS is_overdue_refill,
  
  a.requires_intervention,
  CURRENT_TIMESTAMP() AS adherence_calculated_at
  
FROM adherence_classified a
LEFT JOIN IDENTIFIER('${catalog}.${silver_schema}.silver_patients') p
  ON a.patient_id = p.patient_id
