-- Bronze: raw FHIR Observation labevents resources from the MIMIC-IV demo volume.
CREATE OR REFRESH STREAMING TABLE mimicobservationlabevents
(
  CONSTRAINT expect_valid_id EXPECT (id IS NOT NULL),
  CONSTRAINT expect_resource_type EXPECT (resourceType IS NOT NULL)
)
COMMENT 'Raw FHIR Observation labevents resources (MimicObservationLabevents.ndjson.gz)'
AS SELECT * FROM STREAM(read_files(
  :volume_path,
  format => 'json',
  fileNamePattern => 'MimicObservationLabevents.ndjson.gz'
));