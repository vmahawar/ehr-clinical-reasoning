-- Bronze: raw FHIR Encounter resources (inpatient) from the MIMIC-IV demo volume.
CREATE OR REFRESH STREAMING TABLE mimicencounter
(
  CONSTRAINT expect_valid_id EXPECT (id IS NOT NULL),
  CONSTRAINT expect_resource_type EXPECT (resourceType IS NOT NULL)
)
COMMENT 'Raw FHIR Encounter resources (MimicEncounter.ndjson.gz)'
AS SELECT * FROM STREAM(read_files(
  :volume_path,
  format => 'json',
  fileNamePattern => 'MimicEncounter.ndjson.gz'
));