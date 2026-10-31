-- Bronze: raw FHIR Medication (mix) resources from the MIMIC-IV demo volume.
CREATE OR REFRESH STREAMING TABLE mimicmedicationmix
(
  CONSTRAINT expect_valid_id EXPECT (id IS NOT NULL),
  CONSTRAINT expect_resource_type EXPECT (resourceType IS NOT NULL)
)
COMMENT 'Raw FHIR Medication mix resources (MimicMedicationMix.ndjson.gz)'
AS SELECT * FROM STREAM(read_files(
  :volume_path,
  format => 'json',
  fileNamePattern => 'MimicMedicationMix.ndjson.gz'
));