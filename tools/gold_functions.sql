-- ============================================================
-- UC SQL Functions for EHR-Multi-Agent tools
-- ============================================================
-- These functions query the gold tables and return JSON strings that the
-- agent's ehr_tools.py calls via the Statement Execution API. They were
-- previously created by 5.Silver-to-Gold-Aggregation and are now owned here.
--
-- IMPORTANT: A Spark Declarative Pipeline CANNOT create UC functions, so
-- these DDL statements live outside the pipeline source. They are
-- idempotent (CREATE OR REPLACE) — executed once per workspace by
-- 0.Environment-Setup (which substitutes the placeholders); can also be run
-- via a SQL editor. Placeholders come from config.yaml:
--   {TOOLS} = tools schema (catalog.clinfit_agent_tools) — the functions live here
--   {GOLD}  = gold schema  (catalog.clinfit_agent_gold)  — the tables they read
-- ============================================================

-- 1. get_patient_overview - single row -> max(to_json(named_struct(...)))
CREATE OR REPLACE FUNCTION {TOOLS}.get_patient_overview(p_id STRING)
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
WHERE patient_id = p_id;

-- 2. get_patient_encounters - multi-row -> to_json(collect_list(...))
CREATE OR REPLACE FUNCTION {TOOLS}.get_patient_encounters(p_id STRING)
RETURNS STRING
RETURN SELECT to_json(collect_list(named_struct(
    'care_setting', care_setting,
    'encounter_class', encounter_class,
    'encounter_count', encounter_count,
    'first_encounter', first_encounter,
    'last_encounter', last_encounter
)))
FROM {GOLD}.encounter_summary
WHERE patient_id = p_id;

-- 3. get_patient_conditions
CREATE OR REPLACE FUNCTION {TOOLS}.get_patient_conditions(p_id STRING)
RETURNS STRING
RETURN SELECT to_json(collect_list(named_struct(
    'diagnosis', diagnosis,
    'icd10_code', icd10_code,
    'care_setting', care_setting,
    'occurrence_count', occurrence_count
)))
FROM {GOLD}.condition_summary
WHERE patient_id = p_id;

-- 4. get_patient_medications
CREATE OR REPLACE FUNCTION {TOOLS}.get_patient_medications(p_id STRING)
RETURNS STRING
RETURN SELECT to_json(collect_list(named_struct(
    'medication_name', medication_name,
    'medication_code', medication_code,
    'care_setting', care_setting,
    'dispense_count', dispense_count
)))
FROM {GOLD}.medication_summary
WHERE patient_id = p_id;

-- 5. get_patient_procedures
CREATE OR REPLACE FUNCTION {TOOLS}.get_patient_procedures(p_id STRING)
RETURNS STRING
RETURN SELECT to_json(collect_list(named_struct(
    'procedure_code', procedure_code,
    'procedure_name', procedure_name,
    'care_setting', care_setting,
    'procedure_count', procedure_count
)))
FROM {GOLD}.procedure_summary
WHERE patient_id = p_id;

-- 6. get_patient_vitals
CREATE OR REPLACE FUNCTION {TOOLS}.get_patient_vitals(p_id STRING)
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
WHERE patient_id = p_id;

-- 7. get_clinical_context - single row
CREATE OR REPLACE FUNCTION {TOOLS}.get_clinical_context(p_id STRING)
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
WHERE patient_id = p_id;