-- Bronze: raw FHIR Location resources from the MIMIC-IV demo volume.
CREATE OR REFRESH STREAMING TABLE mimiclocation
(
  CONSTRAINT expect_valid_id EXPECT (id IS NOT NULL),
  CONSTRAINT expect_resource_type EXPECT (resourceType IS NOT NULL)
)
COMMENT 'Raw FHIR Location resources (MimicLocation.ndjson.gz)'
AS SELECT * FROM STREAM(read_files(
  :volume_path,
  format => 'json',
  fileNamePattern => 'MimicLocation.ndjson.gz'
));