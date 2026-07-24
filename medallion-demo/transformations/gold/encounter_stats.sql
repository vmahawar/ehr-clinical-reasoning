-- Gold Layer: Encounter Statistics
--
-- Aggregated encounter metrics for operational analytics.
-- Provides insights into healthcare utilization patterns.
--
-- Business Metrics:
-- - Daily encounter volume by facility
-- - Encounter type distribution
-- - Average duration and length of stay
-- - Peak hour analysis
-- - Provider workload
--
-- Use Cases:
-- - Capacity planning
-- - Staffing optimization
-- - Emergency department metrics
-- - Provider performance tracking

CREATE OR REFRESH MATERIALIZED VIEW gold_encounter_stats
CLUSTER BY (encounter_date, facility_id)
COMMENT "Daily and facility-level encounter statistics for operational reporting"
TBLPROPERTIES (
  "quality" = "gold",
  "purpose" = "analytics"
)
AS
SELECT
  encounter_date,
  facility_id,
  encounter_class,
  
  -- Day of week analysis
  DAYOFWEEK(encounter_date) AS day_of_week,
  CASE DAYOFWEEK(encounter_date)
    WHEN 1 THEN 'Sunday'
    WHEN 2 THEN 'Monday'
    WHEN 3 THEN 'Tuesday'
    WHEN 4 THEN 'Wednesday'
    WHEN 5 THEN 'Thursday'
    WHEN 6 THEN 'Friday'
    ELSE 'Saturday'
  END AS day_name,
  CASE 
    WHEN DAYOFWEEK(encounter_date) IN (1, 7) THEN TRUE 
    ELSE FALSE 
  END AS is_weekend,
  
  -- Volume metrics
  COUNT(encounter_id) AS total_encounters,
  COUNT(DISTINCT patient_id) AS unique_patients,
  COUNT(DISTINCT provider_id) AS unique_providers,
  
  -- Duration metrics
  AVG(duration_hours) AS avg_duration_hours,
  MAX(duration_hours) AS max_duration_hours,
  MIN(duration_hours) AS min_duration_hours,
  
  -- Length of stay for inpatient
  AVG(length_of_stay_days) AS avg_length_of_stay_days,
  MAX(length_of_stay_days) AS max_length_of_stay_days,
  
  -- Completion status
  COUNT(CASE WHEN is_completed = TRUE THEN 1 END) AS completed_encounters,
  COUNT(CASE WHEN is_completed = FALSE THEN 1 END) AS ongoing_encounters,
  ROUND(
    (COUNT(CASE WHEN is_completed = TRUE THEN 1 END) * 100.0) / COUNT(encounter_id),
    2
  ) AS completion_rate,
  
  -- Urgency distribution
  COUNT(CASE WHEN urgency_level = 'High' THEN 1 END) AS high_urgency_count,
  COUNT(CASE WHEN urgency_level = 'Medium' THEN 1 END) AS medium_urgency_count,
  COUNT(CASE WHEN urgency_level = 'Low' THEN 1 END) AS low_urgency_count,
  ROUND(
    (COUNT(CASE WHEN urgency_level = 'High' THEN 1 END) * 100.0) / COUNT(encounter_id),
    2
  ) AS high_urgency_rate,
  
  -- Time of day distribution
  COUNT(CASE WHEN time_of_day = 'Morning' THEN 1 END) AS morning_encounters,
  COUNT(CASE WHEN time_of_day = 'Afternoon' THEN 1 END) AS afternoon_encounters,
  COUNT(CASE WHEN time_of_day = 'Evening' THEN 1 END) AS evening_encounters,
  COUNT(CASE WHEN time_of_day = 'Night' THEN 1 END) AS night_encounters,
  
  -- Determine peak time of day
  CASE
    WHEN COUNT(CASE WHEN time_of_day = 'Morning' THEN 1 END) >= 
         GREATEST(
           COUNT(CASE WHEN time_of_day = 'Morning' THEN 1 END),
           COUNT(CASE WHEN time_of_day = 'Afternoon' THEN 1 END),
           COUNT(CASE WHEN time_of_day = 'Evening' THEN 1 END),
           COUNT(CASE WHEN time_of_day = 'Night' THEN 1 END)
         ) THEN 'Morning'
    WHEN COUNT(CASE WHEN time_of_day = 'Afternoon' THEN 1 END) >= 
         GREATEST(
           COUNT(CASE WHEN time_of_day = 'Morning' THEN 1 END),
           COUNT(CASE WHEN time_of_day = 'Afternoon' THEN 1 END),
           COUNT(CASE WHEN time_of_day = 'Evening' THEN 1 END),
           COUNT(CASE WHEN time_of_day = 'Night' THEN 1 END)
         ) THEN 'Afternoon'
    WHEN COUNT(CASE WHEN time_of_day = 'Evening' THEN 1 END) >= 
         GREATEST(
           COUNT(CASE WHEN time_of_day = 'Morning' THEN 1 END),
           COUNT(CASE WHEN time_of_day = 'Afternoon' THEN 1 END),
           COUNT(CASE WHEN time_of_day = 'Evening' THEN 1 END),
           COUNT(CASE WHEN time_of_day = 'Night' THEN 1 END)
         ) THEN 'Evening'
    ELSE 'Night'
  END AS peak_time,
  
  -- Top diagnosis codes (array aggregation)
  COLLECT_SET(reason_code) AS diagnosis_codes_observed,
  
  -- Quality metrics
  AVG(data_quality_score) AS avg_data_quality_score,
  
  CURRENT_TIMESTAMP() AS stats_generated_at
  
FROM IDENTIFIER('${catalog}.${silver_schema}.silver_encounters')
GROUP BY ALL
