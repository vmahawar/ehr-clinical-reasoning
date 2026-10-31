-- Bronze: raw FHIR Observation datetimeevents resources from the MIMIC-IV demo volume.
CREATE OR REFRESH STREAMING TABLE mimicobservationdatetimeevents
(
  CONSTRAINT expect_valid_id EXPECT (id IS NOT NULL),
  CONSTRAINT expect_resource_type EXPECT (resourceType IS NOT NULL)
)
COMMENT 'Raw FHIR Observation datetimeevents resources (MimicObservationDatetimeevents.ndjson.gz)'
AS SELECT * FROM STREAM(read_files(
  :volume_path,
  format => 'json',
  fileNamePattern => 'MimicObservationDatetimeevents.ndjson.gz'
));