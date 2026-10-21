# ClinFit-Agent: EHR Clinical Reasoning Pipeline

End-to-end Databricks project that builds a medallion (Bronze / Silver / Gold) lakehouse from the MIMIC-IV demo FHIR dataset and deploys **clinfit-agent**, an autonomous clinical reasoning assistant (Databricks App) for longitudinal patient fitness assessment and health deterioration detection. The agent is tested and evaluated with MLflow.

All setup lives in a single notebook, `9.Environment-Setup`. It provisions Unity Catalog objects, creates the end-to-end pipeline **Databricks Job** with a **file arrival trigger** on the raw UC volume, and seeds the volume with the bundled dataset. The pipeline is fully automated: whenever files land in the volume (including the initial seed), the job runs on its own. No notebook needs to be run to trigger the pipeline, and every run is tracked in the Jobs UI (status, task graph, run history).

## Project structure

| Path | Purpose |
| --- | --- |
| `9.Environment-Setup` | Single setup notebook (project root): creates the UC catalog, schemas, and volume; creates/resets the pipeline job with a file arrival trigger; seeds the volume with the bundled FHIR files; verifies everything |
| `notebooks/2.Data-Ingestion-Raw-to-Bronze` | Ingests FHIR ndjson.gz files from the UC volume into Bronze tables |
| `notebooks/3.Bronze-EDA-Data-Exploration` | Exploratory analysis of the Bronze layer |
| `notebooks/4.Bronze-to-Silver-Transformation` | Cleans and conforms Bronze data into Silver tables |
| `notebooks/5.Silver-to-Gold-Aggregation` | Builds Gold, analysis-ready patient-level aggregates |
| `notebooks/6.Agent-App-Create-and-Deploy` | Creates the AI Gateway model service and deploys the `clinfit-agent` Databricks App |
| `notebooks/7.Agent-Prompt-Testing` | Runs test prompts against the deployed agent |
| `notebooks/8.Agent-Evaluation` | Evaluates agent quality with MLflow |
| `clinfit-agent/` | App source: `agent.py`, `ehr_tools.py`, `server.py`, `chat.html`, `app.yaml`, `databricks.yml` |
| `config/config.yaml` | Central configuration (catalog, schemas, app, model service, job name) |
| `setup/setup.py` | `init()` helper: loads config, creates widgets, injects variables into notebooks (incl. `PROJECT_ROOT`, `BASE_PATH`, `NOTEBOOKS_PATH`) |
| `setup/requirements.txt` | Python dependencies for the notebooks |
| `dataset/fhir/` | Bundled MIMIC-IV demo FHIR files (seeded into the volume automatically) |
| `images/` | Project images |
| `experiment/` | MLflow experiment `clinfit-agent-experiment` |

Notebooks in `notebooks/` reference shared assets with relative paths (`../setup`, `../config`). Job task paths are built from `NOTEBOOKS_PATH`, so the project works from any workspace location.

## Job task graph

The job `clinfit-agent-end-to-end-pipeline` (created by `9.Environment-Setup`) contains 7 notebook tasks, all located in `notebooks/`:

```
bronze_ingestion -> bronze_eda
bronze_ingestion -> silver_transform -> gold_aggregation
gold_aggregation -> agent_app_deploy -> agent_prompt_testing -> agent_evaluation
```

| Task | Notebook | Parameters |
| --- | --- | --- |
| `bronze_ingestion` | `2.Data-Ingestion-Raw-to-Bronze` | `volume_path`, `target_schema` |
| `bronze_eda` | `3.Bronze-EDA-Data-Exploration` | `target_schema` |
| `silver_transform` | `4.Bronze-to-Silver-Transformation` | `bronze_schema`, `silver_schema` |
| `gold_aggregation` | `5.Silver-to-Gold-Aggregation` | `silver_schema`, `gold_schema` |
| `agent_app_deploy` | `6.Agent-App-Create-and-Deploy` | none |
| `agent_prompt_testing` | `7.Agent-Prompt-Testing` | none |
| `agent_evaluation` | `8.Agent-Evaluation` | none |

### Trigger and run settings

| Setting | Value | Purpose |
| --- | --- | --- |
| Trigger | File arrival on `volume_path` (UNPAUSED) | Any new or modified file in the volume starts a run |
| `min_time_between_triggers_seconds` | 60 | Minimum gap between two triggered runs |
| `wait_after_last_change_seconds` | 120 | Batches a multi-file upload into a single run |
| `max_concurrent_runs` + queueing | 1, queue enabled | Runs never overlap; extra triggers are queued |

## Getting started

1. **Configure** - review `config/config.yaml` (catalog `healthcare`, schemas `mimic_iv_raw/bronze/silver/gold`, app name, model service, job name). Defaults work in a fresh workspace.
2. **Run `9.Environment-Setup` (once per workspace)** - run all cells top to bottom. In order, it:
   * loads config and installs `setup/requirements.txt`
   * optionally drops the catalog (`DROP_EXISTING`; keep `False` for safe re-runs, `True` is destructive)
   * creates the catalog, schemas, and volume
   * creates the job, or resets it to the latest definition if it already exists, with the file arrival trigger. On an empty volume it waits about 90s so the trigger can initialise before seeding
   * seeds the volume with any missing files from `dataset/fhir/`
   * verifies the catalog, schemas, volume, file count, trigger, and that every task notebook path exists
3. **Pipeline runs automatically** - the seed copy triggers the first run. After that, new files landing in the volume start a new run. No manual trigger is needed.
4. **Monitor** - open the job URL printed by the setup notebook, or go to **Jobs & Pipelines** and select `clinfit-agent-end-to-end-pipeline`. To rerun only failed tasks, use **Repair run** on the failed run. Use **Run now** if you need an ad hoc run without new files.

Re-run `9.Environment-Setup` after changing any task, notebook name, or config value; it is idempotent and resets the job definition.

## Configuration reference

| Key | Default | Description |
| --- | --- | --- |
| `catalog` | `healthcare` | Unity Catalog catalog |
| `schemas.raw/bronze/silver/gold` | `mimic_iv_*` | Schema names per layer |
| `volume_path` | `/Volumes/<catalog>/<raw>/fhir/` | Raw data location (auto-derived if omitted) |
| `dataset_path` | `dataset/fhir` | Bundled dataset seeded into the volume |
| `warehouse_id` | auto-detected | SQL warehouse override |
| `model_service_schema` / `model_service_name` | `agent_services` / `clinfit_agent_llm` | AI Gateway model service used by the app |
| `app_name` | `clinfit-agent` | Databricks App name (workspace-unique) |
| `experiment_name` | `experiment/clinfit-agent-experiment` | MLflow experiment |
| `pipeline.job_name` | `clinfit-agent-end-to-end-pipeline` | Databricks Job name |

## Requirements

* Unity Catalog-enabled workspace with permission to create catalogs, schemas, volumes, apps, and jobs
* Serverless or classic compute for the notebooks and job tasks
* `databricks-sdk` with the `Task` / `JobSettings` job classes (older `JobTaskSettings` is no longer available)

## Troubleshooting

* **No runs visible in the Jobs UI** - the trigger only fires on new or modified files. If the volume was already seeded before the job existed, nothing triggers. Use **Run now** in the Jobs UI or upload a new file to the volume.
* **Trigger shows as paused** - check the job's trigger in the Jobs UI and set it to active, or re-run the job cell in `9.Environment-Setup` (it sets the trigger to `UNPAUSED`).
* **`Unable to access the notebook ...`** - a task's notebook path does not match a notebook in `notebooks/`. Check the *Verify Setup* output (tasks marked not found), fix the name, and re-run `9.Environment-Setup` to reset the job.
* **`NameError: JobTaskSettings`** - use `Task` and `JobSettings` from `databricks.sdk.service.jobs`.
* **`NameError: ws` / `PIPELINE_JOB_ID` in Verify Setup** - run the job creation cell first in the same session.

## Data

Uses the publicly available MIMIC-IV demo dataset in FHIR format. Use is subject to the dataset's PhysioNet license terms.
