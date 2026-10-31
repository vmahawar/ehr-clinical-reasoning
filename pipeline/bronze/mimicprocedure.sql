-- Bronze: raw FHIR Procedure resources from the MIMIC-IV demo volume.
CREATE OR REFRESH STREAMING TABLE mimicprocedure
(
  CONSTRAINT expect_valid_id EXPECT (id IS NOT NULL),
  CONSTRAINT expect_resource_type EXPECT (resourceType IS NOT NULL)
)
COMMENT 'Raw FHIR Procedure resources (MimicProcedure.ndjson.gz)'
AS SELECT * FROM STREAM(read_files(
  :volume_path,
  format => 'json',
  fileNamePattern => 'MimicProcedure.ndjson.gz'
));