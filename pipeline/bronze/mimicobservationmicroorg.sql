-- Bronze: raw FHIR Observation microbiology organism resources from the MIMIC-IV demo volume.
CREATE OR REFRESH STREAMING TABLE mimicobservationmicroorg
(
  CONSTRAINT expect_valid_id EXPECT (id IS NOT NULL),
  CONSTRAINT expect_resource_type EXPECT (resourceType IS NOT NULL)
)
COMMENT 'Raw FHIR Observation microbiology organism resources (MimicObservationMicroOrg.ndjson.gz)'
AS SELECT * FROM STREAM(read_files(
  :volume_path,
  format => 'json',
  fileNamePattern => 'MimicObservationMicroOrg.ndjson.gz'
));