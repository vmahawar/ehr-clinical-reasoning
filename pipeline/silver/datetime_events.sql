-- Silver: ICU datetime events (e.g. line/catheter insertion/removal times).
CREATE OR REFRESH MATERIALIZED VIEW clinfit_agent_silver.datetime_events
(
  CONSTRAINT expect_observation_id EXPECT (observation_id IS NOT NULL),
  CONSTRAINT expect_patient_id EXPECT (patient_id IS NOT NULL)
)
COMMENT 'ICU datetime events'
AS SELECT
  id AS observation_id,
  regexp_replace(subject.reference, 'Patient/', '') AS patient_id,
  encounter.reference AS encounter_ref,
  try_element_at(code.coding, 1).display AS event_type,
  effectiveDateTime AS effective_datetime,
  valueDateTime AS value_datetime,
  status
FROM clinfit_agent_bronze.mimicobservationdatetimeevents;