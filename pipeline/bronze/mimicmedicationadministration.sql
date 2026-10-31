-- Bronze: raw FHIR MedicationAdministration resources from the MIMIC-IV demo volume.
CREATE OR REFRESH STREAMING TABLE mimicmedicationadministration
(
  CONSTRAINT expect_valid_id EXPECT (id IS NOT NULL),
  CONSTRAINT expect_resource_type EXPECT (resourceType IS NOT NULL)
)
COMMENT 'Raw FHIR MedicationAdministration resources (MimicMedicationAdministration.ndjson.gz)'
AS SELECT * FROM STREAM(read_files(
  :volume_path,
  format => 'json',
  fileNamePattern => 'MimicMedicationAdministration.ndjson.gz'
));