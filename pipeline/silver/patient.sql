-- Silver: flattened FHIR patients (from 4.Bronze-to-Silver-Transformation).
CREATE OR REFRESH MATERIALIZED VIEW clinfit_agent_silver.patient
(
  CONSTRAINT expect_patient_id EXPECT (patient_id IS NOT NULL)
)
COMMENT 'Cleaned patient demographics with race/ethnicity parsed from US-Core extensions'
AS SELECT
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
FROM clinfit_agent_bronze.mimicpatient;