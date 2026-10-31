-- Bronze: raw FHIR Condition resources (ED) from the MIMIC-IV demo volume.
CREATE OR REFRESH STREAMING TABLE mimicconditioned
(
  CONSTRAINT expect_valid_id EXPECT (id IS NOT NULL),
  CONSTRAINT expect_resource_type EXPECT (resourceType IS NOT NULL)
)
COMMENT 'Raw FHIR Condition ED resources (MimicConditionED.ndjson.gz)'
AS SELECT * FROM STREAM(read_files(
  :volume_path,
  format => 'json',
  fileNamePattern => 'MimicConditionED.ndjson.gz'
));