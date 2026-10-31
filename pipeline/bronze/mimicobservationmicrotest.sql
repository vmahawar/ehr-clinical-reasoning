-- Bronze: raw FHIR Observation microbiology test resources from the MIMIC-IV demo volume.
CREATE OR REFRESH STREAMING TABLE mimicobservationmicrotest
(
  CONSTRAINT expect_valid_id EXPECT (id IS NOT NULL),
  CONSTRAINT expect_resource_type EXPECT (resourceType IS NOT NULL)
)
COMMENT 'Raw FHIR Observation microbiology test resources (MimicObservationMicroTest.ndjson.gz)'
AS SELECT * FROM STREAM(read_files(
  :volume_path,
  format => 'json',
  fileNamePattern => 'MimicObservationMicroTest.ndjson.gz'
));