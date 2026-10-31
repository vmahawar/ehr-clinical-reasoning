-- Bronze: raw FHIR Observation ED vital-signs resources from the MIMIC-IV demo volume.
CREATE OR REFRESH STREAMING TABLE mimicobservationvitalsignsed
(
  CONSTRAINT expect_valid_id EXPECT (id IS NOT NULL),
  CONSTRAINT expect_resource_type EXPECT (resourceType IS NOT NULL)
)
COMMENT 'Raw FHIR Observation ED vital-signs resources (MimicObservationVitalSignsED.ndjson.gz)'
AS SELECT * FROM STREAM(read_files(
  :volume_path,
  format => 'json',
  fileNamePattern => 'MimicObservationVitalSignsED.ndjson.gz'
));