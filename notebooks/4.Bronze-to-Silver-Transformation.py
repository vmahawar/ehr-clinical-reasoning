# Databricks notebook source
# DBTITLE 1,Bronze to Silver Transformation
# MAGIC %md
# MAGIC # Bronze to Silver Transformation
# MAGIC
# MAGIC Transforms raw FHIR R4 bronze tables into cleaned, flattened silver tables. Schema names are loaded from config.yaml.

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
init()  # Injects BRONZE, SILVER, GOLD, etc. into global scope

print(f"Bronze: {BRONZE}")
print(f"Silver: {SILVER}")

# COMMAND ----------

# DBTITLE 1,Create Silver Schema
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SILVER}")
print(f"Schema {SILVER} ready")

# COMMAND ----------

# DBTITLE 1,Silver Patient
spark.sql(f"""
CREATE OR REPLACE TABLE {SILVER}.patient AS
SELECT
  id AS patient_id,
  gender,
  birthDate AS birth_date,
  try_element_at(identifier, 1).value AS mimic_id,
  try_element_at(maritalStatus.coding, 1).code AS marital_status,
  try_element_at(name, 1).family AS last_name,
  try_element_at(
    filter(
      try_element_at(
        filter(extension, x -> x.url LIKE '%us-core-race'),
        1
      ).extension,
      x -> x.url = 'text'
    ),
    1
  ).valueString AS race,
  try_element_at(
    filter(
      try_element_at(
        filter(extension, x -> x.url LIKE '%us-core-ethnicity'),
        1
      ).extension,
      x -> x.url = 'text'
    ),
    1
  ).valueString AS ethnicity
FROM {BRONZE}.mimicpatient
""")
print(f"Created {SILVER}.patient")

# COMMAND ----------

# DBTITLE 1,Silver Encounter
spark.sql(f"""
CREATE OR REPLACE TABLE {SILVER}.encounter AS
SELECT
  id AS encounter_id,
  regexp_replace(subject.reference, 'Patient/', '') AS patient_id,
  'General' AS care_setting,
  class.display AS encounter_class,
  period.start AS period_start,
  period.end AS period_end,
  try_element_at(priority.coding, 1).display AS priority,
  try_element_at(serviceType.coding, 1).code AS service_type,
  status
FROM {BRONZE}.mimicencounter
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
FROM {BRONZE}.mimicencountered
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
FROM {BRONZE}.mimicencountericu
""")
print(f"Created {SILVER}.encounter")

# COMMAND ----------

# DBTITLE 1,Silver Condition
spark.sql(f"""
CREATE OR REPLACE TABLE {SILVER}.condition AS
SELECT
  id AS condition_id,
  regexp_replace(subject.reference, 'Patient/', '') AS patient_id,
  encounter.reference AS encounter_ref,
  'General' AS care_setting,
  try_element_at(code.coding, 1).code AS icd10_code,
  try_element_at(code.coding, 1).display AS diagnosis
FROM {BRONZE}.mimiccondition
UNION ALL
SELECT
  id AS condition_id,
  regexp_replace(subject.reference, 'Patient/', '') AS patient_id,
  encounter.reference AS encounter_ref,
  'ED' AS care_setting,
  try_element_at(code.coding, 1).code AS icd10_code,
  try_element_at(code.coding, 1).display AS diagnosis
FROM {BRONZE}.mimicconditioned
""")
print(f"Created {SILVER}.condition")

# COMMAND ----------

# DBTITLE 1,Silver Medication
spark.sql(f"""
CREATE OR REPLACE TABLE {SILVER}.medication AS
SELECT
  id AS medication_id,
  regexp_replace(subject.reference, 'Patient/', '') AS patient_id,
  'General' AS care_setting,
  try_element_at(medicationCodeableConcept.coding, 1).code AS medication_code,
  CAST(NULL AS STRING) AS medication_text,
  context.reference AS encounter_ref,
  CAST(NULL AS STRING) AS when_handed_over,
  status
FROM {BRONZE}.mimicmedicationdispense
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
FROM {BRONZE}.mimicmedicationdispenseed
""")
print(f"Created {SILVER}.medication")

# COMMAND ----------

# DBTITLE 1,Silver Procedure
spark.sql(f"""
CREATE OR REPLACE TABLE {SILVER}.procedure AS
SELECT
  id AS procedure_id,
  regexp_replace(subject.reference, 'Patient/', '') AS patient_id,
  'General' AS care_setting,
  try_element_at(code.coding, 1).code AS procedure_code,
  try_element_at(code.coding, 1).display AS procedure_name,
  performedDateTime AS performed_date,
  encounter.reference AS encounter_ref,
  status
FROM {BRONZE}.mimicprocedure
UNION ALL
SELECT
  id AS procedure_id,
  regexp_replace(subject.reference, 'Patient/', '') AS patient_id,
  'ED' AS care_setting,
  try_element_at(code.coding, 1).code AS procedure_code,
  try_element_at(code.coding, 1).display AS procedure_name,
  performedDateTime AS performed_date,
  encounter.reference AS encounter_ref,
  status
FROM {BRONZE}.mimicprocedureed
UNION ALL
SELECT
  id AS procedure_id,
  regexp_replace(subject.reference, 'Patient/', '') AS patient_id,
  'ICU' AS care_setting,
  try_element_at(code.coding, 1).code AS procedure_code,
  try_element_at(code.coding, 1).display AS procedure_name,
  performedPeriod.start AS performed_date,
  encounter.reference AS encounter_ref,
  status
FROM {BRONZE}.mimicprocedureicu
""")
print(f"Created {SILVER}.procedure")

# COMMAND ----------

# DBTITLE 1,Silver Vital Signs
spark.sql(f"""
CREATE OR REPLACE TABLE {SILVER}.vital_signs AS
SELECT
  id AS observation_id,
  regexp_replace(subject.reference, 'Patient/', '') AS patient_id,
  encounter.reference AS encounter_ref,
  try_element_at(code.coding, 1).display AS vital_type,
  effectiveDateTime AS effective_datetime,
  valueQuantity.value AS value,
  valueQuantity.unit AS unit,
  status
FROM {BRONZE}.mimicobservationchartevents
WHERE valueQuantity.value IS NOT NULL
""")
print(f"Created {SILVER}.vital_signs")

# COMMAND ----------

# DBTITLE 1,Silver Lab Results
spark.sql(f"""
CREATE OR REPLACE TABLE {SILVER}.lab_results AS
SELECT
  id AS observation_id,
  regexp_replace(subject.reference, 'Patient/', '') AS patient_id,
  try_element_at(code.coding, 1).display AS lab_test,
  effectiveDateTime AS effective_datetime,
  valueQuantity.value AS value,
  valueQuantity.unit AS unit,
  specimen.reference AS specimen_ref,
  try_element_at(referenceRange, 1).low.value AS reference_low,
  try_element_at(referenceRange, 1).high.value AS reference_high,
  status
FROM {BRONZE}.mimicobservationlabevents
WHERE valueQuantity.value IS NOT NULL
""")
print(f"Created {SILVER}.lab_results")

# COMMAND ----------

# DBTITLE 1,Silver ED Observations
spark.sql(f"""
CREATE OR REPLACE TABLE {SILVER}.ed_observations AS
SELECT
  id AS observation_id,
  regexp_replace(subject.reference, 'Patient/', '') AS patient_id,
  encounter.reference AS encounter_ref,
  try_element_at(code.coding, 1).display AS observation_type,
  effectiveDateTime AS effective_datetime,
  valueString AS value_string,
  status
FROM {BRONZE}.mimicobservationed
""")
print(f"Created {SILVER}.ed_observations")

# COMMAND ----------

# DBTITLE 1,Silver Output Events
spark.sql(f"""
CREATE OR REPLACE TABLE {SILVER}.output_events AS
SELECT
  id AS observation_id,
  regexp_replace(subject.reference, 'Patient/', '') AS patient_id,
  encounter.reference AS encounter_ref,
  try_element_at(code.coding, 1).display AS output_type,
  effectiveDateTime AS effective_datetime,
  valueQuantity.value AS value,
  valueQuantity.unit AS unit,
  status
FROM {BRONZE}.mimicobservationoutputevents
WHERE valueQuantity.value IS NOT NULL
""")
print(f"Created {SILVER}.output_events")

# COMMAND ----------

# DBTITLE 1,Silver Datetime Events
spark.sql(f"""
CREATE OR REPLACE TABLE {SILVER}.datetime_events AS
SELECT
  id AS observation_id,
  regexp_replace(subject.reference, 'Patient/', '') AS patient_id,
  encounter.reference AS encounter_ref,
  try_element_at(code.coding, 1).display AS event_type,
  effectiveDateTime AS effective_datetime,
  valueDateTime AS value_datetime,
  status
FROM {BRONZE}.mimicobservationdatetimeevents
""")
print(f"Created {SILVER}.datetime_events")

# COMMAND ----------

# DBTITLE 1,Silver Specimen
spark.sql(f"""
CREATE OR REPLACE TABLE {SILVER}.specimen AS
SELECT
  id AS specimen_id,
  regexp_replace(subject.reference, 'Patient/', '') AS patient_id,
  try_element_at(type.coding, 1).display AS specimen_type,
  collection.collectedDateTime AS collected_datetime
FROM {BRONZE}.mimicspecimen
""")
print(f"Created {SILVER}.specimen")

# COMMAND ----------

# DBTITLE 1,Verify Silver Layer
# Verify silver layer row counts
silver_tables = [
    ("patient",        f"{SILVER}.patient",        100),
    ("encounter",       f"{SILVER}.encounter",       637),
    ("condition",       f"{SILVER}.condition",       5051),
    ("medication",      f"{SILVER}.medication",      15375),
    ("procedure",       f"{SILVER}.procedure",       3450),
    ("vital_signs",     f"{SILVER}.vital_signs",     257474),
    ("lab_results",     f"{SILVER}.lab_results",     2),
    ("ed_observations",  f"{SILVER}.ed_observations",  2742),
    ("output_events",   f"{SILVER}.output_events",   9362),
    ("datetime_events", f"{SILVER}.datetime_events", 15280),
    ("specimen",        f"{SILVER}.specimen",        1336),
]

results = []
for name, table, expected in silver_tables:
    actual = spark.table(table).count()
    match = "OK" if actual == expected else "MISMATCH"
    results.append((name, expected, actual, match))

display(spark.createDataFrame(results, ["silver_table", "expected_rows", "actual_rows", "status"]))

# COMMAND ----------

