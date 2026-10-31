-- Bronze: raw FHIR Observation microbiology susceptibility resources from the MIMIC-IV demo volume.
CREATE OR REFRESH STREAMING TABLE mimicobservationmicrosusc
(
  CONSTRAINT expect_valid_id EXPECT (id IS NOT NULL),
  CONSTRAINT expect_resource_type EXPECT (resourceType IS NOT NULL)
)
COMMENT 'Raw FHIR Observation microbiology susceptibility resources (MimicObservationMicroSusc.ndjson.gz)'
AS SELECT * FROM STREAM(read_files(
  :volume_path,
  format => 'json',
  fileNamePattern => 'MimicObservationMicroSusc.ndjson.gz'
));