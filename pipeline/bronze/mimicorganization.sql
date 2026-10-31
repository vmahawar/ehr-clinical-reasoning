-- Bronze: raw FHIR Organization resources from the MIMIC-IV demo volume.
CREATE OR REFRESH STREAMING TABLE mimicorganization
(
  CONSTRAINT expect_valid_id EXPECT (id IS NOT NULL),
  CONSTRAINT expect_resource_type EXPECT (resourceType IS NOT NULL)
)
COMMENT 'Raw FHIR Organization resources (MimicOrganization.ndjson.gz)'
AS SELECT * FROM STREAM(read_files(
  :volume_path,
  format => 'json',
  fileNamePattern => 'MimicOrganization.ndjson.gz'
));