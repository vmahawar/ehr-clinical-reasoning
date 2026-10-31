-- Bronze: raw FHIR Encounter resources (ICU) from the MIMIC-IV demo volume.
CREATE OR REFRESH STREAMING TABLE mimicencountericu
(
  CONSTRAINT expect_valid_id EXPECT (id IS NOT NULL),
  CONSTRAINT expect_resource_type EXPECT (resourceType IS NOT NULL)
)
COMMENT 'Raw FHIR Encounter ICU resources (MimicEncounterICU.ndjson.gz)'
AS SELECT * FROM STREAM(read_files(
  :volume_path,
  format => 'json',
  fileNamePattern => 'MimicEncounterICU.ndjson.gz'
));