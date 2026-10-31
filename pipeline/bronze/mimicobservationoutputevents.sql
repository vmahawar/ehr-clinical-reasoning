-- Bronze: raw FHIR Observation outputevents resources from the MIMIC-IV demo volume.
CREATE OR REFRESH STREAMING TABLE mimicobservationoutputevents
(
  CONSTRAINT expect_valid_id EXPECT (id IS NOT NULL),
  CONSTRAINT expect_resource_type EXPECT (resourceType IS NOT NULL)
)
COMMENT 'Raw FHIR Observation outputevents resources (MimicObservationOutputevents.ndjson.gz)'
AS SELECT * FROM STREAM(read_files(
  :volume_path,
  format => 'json',
  fileNamePattern => 'MimicObservationOutputevents.ndjson.gz'
));