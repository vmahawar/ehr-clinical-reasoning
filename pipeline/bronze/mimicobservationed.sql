-- Bronze: raw FHIR Observation ED resources from the MIMIC-IV demo volume.
CREATE OR REFRESH STREAMING TABLE mimicobservationed
(
  CONSTRAINT expect_valid_id EXPECT (id IS NOT NULL),
  CONSTRAINT expect_resource_type EXPECT (resourceType IS NOT NULL)
)
COMMENT 'Raw FHIR Observation ED resources (MimicObservationED.ndjson.gz)'
AS SELECT * FROM STREAM(read_files(
  :volume_path,
  format => 'json',
  fileNamePattern => 'MimicObservationED.ndjson.gz'
));