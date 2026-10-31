-- Bronze: raw FHIR Patient resources from the MIMIC-IV demo volume.
-- Ingested incrementally via Auto Loader; each streaming table watches the
-- volume and picks up new matching files on every pipeline update.
CREATE OR REFRESH STREAMING TABLE mimicpatient
(
  CONSTRAINT expect_valid_id EXPECT (id IS NOT NULL),
  CONSTRAINT expect_resource_type EXPECT (resourceType IS NOT NULL)
)
COMMENT 'Raw FHIR Patient resources (MimicPatient.ndjson.gz)'
AS SELECT * FROM STREAM(read_files(
  :volume_path,
  format => 'json',
  fileNamePattern => 'MimicPatient.ndjson.gz'
));