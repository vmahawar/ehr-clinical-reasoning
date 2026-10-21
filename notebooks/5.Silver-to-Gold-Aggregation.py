# Databricks notebook source
# DBTITLE 1,Silver to Gold Aggregation
# MAGIC %md
# MAGIC # Silver to Gold Aggregation
# MAGIC
# MAGIC Aggregates silver tables into patient-level gold summary tables. Schema names are loaded from config.yaml.

# COMMAND ----------

# DBTITLE 1,Load Config
# ── Setup: install libs + load config ───────────────────────
# Notebook lives in <project>/notebooks/, so shared setup/config are one level up
%pip install -r ../setup/requirements.txt -q
import sys, importlib
sys.path.insert(0, "../setup")
if 'setup' in sys.modules:
    importlib.reload(sys.modules['setup'])
from setup import init
init()  # Injects SILVER, GOLD, etc. into global scope

print(f"Silver: {SILVER}")
print(f"Gold: {GOLD}")

# COMMAND ----------

# DBTITLE 1,Create Gold Schema
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {GOLD}")
print(f"Schema {GOLD} ready")

# COMMAND ----------

# DBTITLE 1,Gold Patient Overview
spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.patient_overview AS
SELECT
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
FROM {SILVER}.patient p
LEFT JOIN (
  SELECT patient_id, COUNT(*) AS encounter_count,
         MIN(period_start) AS first_encounter_date,
         MAX(period_end) AS last_encounter_date
  FROM {SILVER}.encounter
  GROUP BY patient_id
) e ON p.patient_id = e.patient_id
LEFT JOIN (
  SELECT patient_id, COUNT(*) AS condition_count
  FROM {SILVER}.condition
  GROUP BY patient_id
) c ON p.patient_id = c.patient_id
LEFT JOIN (
  SELECT patient_id, COUNT(*) AS medication_count
  FROM {SILVER}.medication
  GROUP BY patient_id
) m ON p.patient_id = m.patient_id
LEFT JOIN (
  SELECT patient_id, COUNT(*) AS procedure_count
  FROM {SILVER}.procedure
  GROUP BY patient_id
) pr ON p.patient_id = pr.patient_id
""")
print(f"Created {GOLD}.patient_overview")

# COMMAND ----------

# DBTITLE 1,Gold Encounter Summary
spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.encounter_summary AS
SELECT
  patient_id,
  care_setting,
  encounter_class,
  COUNT(*) AS encounter_count,
  MIN(period_start) AS first_encounter,
  MAX(period_end) AS last_encounter
FROM {SILVER}.encounter
GROUP BY patient_id, care_setting, encounter_class
ORDER BY patient_id, care_setting
""")
print(f"Created {GOLD}.encounter_summary")

# COMMAND ----------

# DBTITLE 1,Gold Condition Summary
spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.condition_summary AS
SELECT
  patient_id,
  diagnosis,
  icd10_code,
  care_setting,
  COUNT(*) AS occurrence_count
FROM {SILVER}.condition
WHERE diagnosis IS NOT NULL
GROUP BY patient_id, diagnosis, icd10_code, care_setting
ORDER BY patient_id, occurrence_count DESC
""")
print(f"Created {GOLD}.condition_summary")

# COMMAND ----------

# DBTITLE 1,Gold Medication Summary
spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.medication_summary AS
SELECT
  patient_id,
  COALESCE(medication_text, medication_code) AS medication_name,
  medication_code,
  care_setting,
  COUNT(*) AS dispense_count
FROM {SILVER}.medication
GROUP BY patient_id, medication_text, medication_code, care_setting
ORDER BY patient_id, dispense_count DESC
""")
print(f"Created {GOLD}.medication_summary")

# COMMAND ----------

# DBTITLE 1,Gold Procedure Summary
spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.procedure_summary AS
SELECT
  patient_id,
  procedure_code,
  procedure_name,
  care_setting,
  COUNT(*) AS procedure_count
FROM {SILVER}.procedure
WHERE procedure_name IS NOT NULL
GROUP BY patient_id, procedure_code, procedure_name, care_setting
ORDER BY patient_id, procedure_count DESC
""")
print(f"Created {GOLD}.procedure_summary")

# COMMAND ----------

# DBTITLE 1,Gold Vital Signs Summary
spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.vital_signs_summary AS
SELECT
  patient_id,
  vital_type,
  unit,
  COUNT(*) AS observation_count,
  ROUND(AVG(value), 1) AS avg_value,
  MIN(value) AS min_value,
  MAX(value) AS max_value,
  MAX(effective_datetime) AS last_recorded
FROM {SILVER}.vital_signs
GROUP BY patient_id, vital_type, unit
ORDER BY patient_id, vital_type
""")
print(f"Created {GOLD}.vital_signs_summary")

# COMMAND ----------

# DBTITLE 1,Gold Clinical Context
spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.clinical_context AS
WITH encounter_stats AS (
  SELECT patient_id,
    COUNT(*) AS total_encounters,
    SUM(CASE WHEN care_setting = 'General' THEN 1 ELSE 0 END) AS general_encounters,
    SUM(CASE WHEN care_setting = 'ED' THEN 1 ELSE 0 END) AS ed_encounters,
    SUM(CASE WHEN care_setting = 'ICU' THEN 1 ELSE 0 END) AS icu_encounters,
    MIN(period_start) AS first_encounter,
    MAX(period_end) AS last_encounter
  FROM {SILVER}.encounter
  GROUP BY patient_id
),
condition_stats AS (
  SELECT patient_id,
    COUNT(*) AS total_conditions,
    COUNT(DISTINCT diagnosis) AS distinct_diagnoses
  FROM {SILVER}.condition
  GROUP BY patient_id
),
medication_stats AS (
  SELECT patient_id,
    COUNT(*) AS total_dispenses,
    COUNT(DISTINCT medication_code) AS distinct_medications
  FROM {SILVER}.medication
  GROUP BY patient_id
),
procedure_stats AS (
  SELECT patient_id,
    COUNT(*) AS total_procedures,
    COUNT(DISTINCT procedure_code) AS distinct_procedures
  FROM {SILVER}.procedure
  GROUP BY patient_id
),
vital_stats AS (
  SELECT patient_id,
    COUNT(*) AS total_vital_observations,
    COUNT(DISTINCT vital_type) AS distinct_vital_types,
    MAX(effective_datetime) AS last_vital_recorded
  FROM {SILVER}.vital_signs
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
FROM {SILVER}.patient p
LEFT JOIN encounter_stats es ON p.patient_id = es.patient_id
LEFT JOIN condition_stats cs ON p.patient_id = cs.patient_id
LEFT JOIN medication_stats ms ON p.patient_id = ms.patient_id
LEFT JOIN procedure_stats ps ON p.patient_id = ps.patient_id
LEFT JOIN vital_stats vs ON p.patient_id = vs.patient_id
""")
print(f"Created {GOLD}.clinical_context")

# COMMAND ----------

# DBTITLE 1,Verify Gold Layer
# Verify gold layer row counts
gold_tables = [
    ("patient_overview",    f"{GOLD}.patient_overview",    100),
    ("encounter_summary",    f"{GOLD}.encounter_summary",    None),
    ("condition_summary",   f"{GOLD}.condition_summary",   None),
    ("medication_summary",  f"{GOLD}.medication_summary",   None),
    ("procedure_summary",   f"{GOLD}.procedure_summary",   None),
    ("vital_signs_summary", f"{GOLD}.vital_signs_summary", None),
    ("clinical_context",    f"{GOLD}.clinical_context",    100),
]

results = []
for name, table, expected in gold_tables:
    actual = spark.table(table).count()
    status = "OK" if (expected is None or actual == expected) else "MISMATCH"
    results.append((name, str(expected) if expected else "variable", actual, status))

display(spark.createDataFrame(results, ["gold_table", "expected_rows", "actual_rows", "status"]))

# COMMAND ----------

# DBTITLE 1,Create UC Functions for Agent Tools
# ============================================================
# Create UC SQL Functions for EHR-Multi-Agent tools
# These functions query the gold tables and return JSON strings
# that the agent's ehr_tools.py calls via the Statement Execution API.
# ============================================================

# 1. get_patient_overview - single row -> max(to_json(named_struct(...)))
spark.sql(f"""
CREATE OR REPLACE FUNCTION {GOLD}.get_patient_overview(p_id STRING)
RETURNS STRING
RETURN SELECT max(to_json(named_struct(
    'patient_id', patient_id,
    'gender', gender,
    'birth_date', birth_date,
    'mimic_id', mimic_id,
    'marital_status', marital_status,
    'race', race,
    'ethnicity', ethnicity,
    'encounter_count', encounter_count,
    'first_encounter_date', first_encounter_date,
    'last_encounter_date', last_encounter_date,
    'condition_count', condition_count,
    'medication_count', medication_count,
    'procedure_count', procedure_count
)))
FROM {GOLD}.patient_overview
WHERE patient_id = p_id
""")

# 2. get_patient_encounters - multi-row -> to_json(collect_list(...))
spark.sql(f"""
CREATE OR REPLACE FUNCTION {GOLD}.get_patient_encounters(p_id STRING)
RETURNS STRING
RETURN SELECT to_json(collect_list(named_struct(
    'care_setting', care_setting,
    'encounter_class', encounter_class,
    'encounter_count', encounter_count,
    'first_encounter', first_encounter,
    'last_encounter', last_encounter
)))
FROM {GOLD}.encounter_summary
WHERE patient_id = p_id
""")

# 3. get_patient_conditions
spark.sql(f"""
CREATE OR REPLACE FUNCTION {GOLD}.get_patient_conditions(p_id STRING)
RETURNS STRING
RETURN SELECT to_json(collect_list(named_struct(
    'diagnosis', diagnosis,
    'icd10_code', icd10_code,
    'care_setting', care_setting,
    'occurrence_count', occurrence_count
)))
FROM {GOLD}.condition_summary
WHERE patient_id = p_id
""")

# 4. get_patient_medications
spark.sql(f"""
CREATE OR REPLACE FUNCTION {GOLD}.get_patient_medications(p_id STRING)
RETURNS STRING
RETURN SELECT to_json(collect_list(named_struct(
    'medication_name', medication_name,
    'medication_code', medication_code,
    'care_setting', care_setting,
    'dispense_count', dispense_count
)))
FROM {GOLD}.medication_summary
WHERE patient_id = p_id
""")

# 5. get_patient_procedures
spark.sql(f"""
CREATE OR REPLACE FUNCTION {GOLD}.get_patient_procedures(p_id STRING)
RETURNS STRING
RETURN SELECT to_json(collect_list(named_struct(
    'procedure_code', procedure_code,
    'procedure_name', procedure_name,
    'care_setting', care_setting,
    'procedure_count', procedure_count
)))
FROM {GOLD}.procedure_summary
WHERE patient_id = p_id
""")

# 6. get_patient_vitals
spark.sql(f"""
CREATE OR REPLACE FUNCTION {GOLD}.get_patient_vitals(p_id STRING)
RETURNS STRING
RETURN SELECT to_json(collect_list(named_struct(
    'vital_type', vital_type,
    'unit', unit,
    'observation_count', observation_count,
    'avg_value', avg_value,
    'min_value', min_value,
    'max_value', max_value,
    'last_recorded', last_recorded
)))
FROM {GOLD}.vital_signs_summary
WHERE patient_id = p_id
""")

# 7. get_clinical_context - single row
spark.sql(f"""
CREATE OR REPLACE FUNCTION {GOLD}.get_clinical_context(p_id STRING)
RETURNS STRING
RETURN SELECT max(to_json(named_struct(
    'patient_id', patient_id,
    'total_encounters', total_encounters,
    'general_encounters', general_encounters,
    'ed_encounters', ed_encounters,
    'icu_encounters', icu_encounters,
    'first_encounter', first_encounter,
    'last_encounter', last_encounter,
    'total_conditions', total_conditions,
    'distinct_diagnoses', distinct_diagnoses,
    'total_dispenses', total_dispenses,
    'distinct_medications', distinct_medications,
    'total_procedures', total_procedures,
    'distinct_procedures', distinct_procedures
)))
FROM {GOLD}.clinical_context
WHERE patient_id = p_id
""")

print(f"Created 7 UC SQL functions in {GOLD}")
print("Functions: get_patient_overview, get_patient_encounters, get_patient_conditions,")
print("           get_patient_medications, get_patient_procedures, get_patient_vitals,")
print("           get_clinical_context")