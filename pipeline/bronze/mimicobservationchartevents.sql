-- Bronze: raw FHIR Observation chartevents resources from the MIMIC-IV demo volume.
CREATE OR REFRESH STREAMING TABLE mimicobservationchartevents
(
  CONSTRAINT expect_valid_id EXPECT (id IS NOT NULL),
  CONSTRAINT expect_resource_type EXPECT (resourceType IS NOT NULL)
)
COMMENT 'Raw FHIR Observation chartevents resources (MimicObservationChartevents.ndjson.gz)'
AS SELECT * FROM STREAM(read_files(
  :volume_path,
  format => 'json',
  fileNamePattern => 'MimicObservationChartevents.ndjson.gz'
));