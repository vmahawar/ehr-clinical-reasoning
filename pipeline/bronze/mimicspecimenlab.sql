-- Bronze: raw FHIR Specimen lab resources from the MIMIC-IV demo volume.
CREATE OR REFRESH STREAMING TABLE mimicspecimenlab
(
  CONSTRAINT expect_valid_id EXPECT (id IS NOT NULL),
  CONSTRAINT expect_resource_type EXPECT (resourceType IS NOT NULL)
)
COMMENT 'Raw FHIR Specimen lab resources (MimicSpecimenLab.ndjson.gz)'
AS SELECT * FROM STREAM(read_files(
  :volume_path,
  format => 'json',
  fileNamePattern => 'MimicSpecimenLab.ndjson.gz'
));