-- Bronze: raw FHIR MedicationAdministration ICU resources from the MIMIC-IV demo volume.
CREATE OR REFRESH STREAMING TABLE mimicmedicationadministrationicu
(
  CONSTRAINT expect_valid_id EXPECT (id IS NOT NULL),
  CONSTRAINT expect_resource_type EXPECT (resourceType IS NOT NULL)
)
COMMENT 'Raw FHIR MedicationAdministration ICU resources (MimicMedicationAdministrationICU.ndjson.gz)'
AS SELECT * FROM STREAM(read_files(
  :volume_path,
  format => 'json',
  fileNamePattern => 'MimicMedicationAdministrationICU.ndjson.gz'
));