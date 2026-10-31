-- Bronze: raw FHIR Medication resources from the MIMIC-IV demo volume.
CREATE OR REFRESH STREAMING TABLE mimicmedication
(
  CONSTRAINT expect_valid_id EXPECT (id IS NOT NULL),
  CONSTRAINT expect_resource_type EXPECT (resourceType IS NOT NULL)
)
COMMENT 'Raw FHIR Medication resources (MimicMedication.ndjson.gz)'
AS SELECT * FROM STREAM(read_files(
  :volume_path,
  format => 'json',
  fileNamePattern => 'MimicMedication.ndjson.gz'
));