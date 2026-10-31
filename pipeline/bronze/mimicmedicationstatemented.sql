-- Bronze: raw FHIR MedicationStatement ED resources from the MIMIC-IV demo volume.
CREATE OR REFRESH STREAMING TABLE mimicmedicationstatemented
(
  CONSTRAINT expect_valid_id EXPECT (id IS NOT NULL),
  CONSTRAINT expect_resource_type EXPECT (resourceType IS NOT NULL)
)
COMMENT 'Raw FHIR MedicationStatement ED resources (MimicMedicationStatementED.ndjson.gz)'
AS SELECT * FROM STREAM(read_files(
  :volume_path,
  format => 'json',
  fileNamePattern => 'MimicMedicationStatementED.ndjson.gz'
));