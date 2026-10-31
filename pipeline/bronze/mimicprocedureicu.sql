-- Bronze: raw FHIR Procedure ICU resources from the MIMIC-IV demo volume.
CREATE OR REFRESH STREAMING TABLE mimicprocedureicu
(
  CONSTRAINT expect_valid_id EXPECT (id IS NOT NULL),
  CONSTRAINT expect_resource_type EXPECT (resourceType IS NOT NULL)
)
COMMENT 'Raw FHIR Procedure ICU resources (MimicProcedureICU.ndjson.gz)'
AS SELECT * FROM STREAM(read_files(
  :volume_path,
  format => 'json',
  fileNamePattern => 'MimicProcedureICU.ndjson.gz'
));