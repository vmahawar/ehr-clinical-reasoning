# ClinFit-Agent: EHR Clinical Reasoning Pipeline

End-to-end Databricks project that builds a medallion (Bronze / Silver / Gold) lakehouse from the MIMIC-IV demo FHIR dataset and deploys **clinfit-agent**, an autonomous clinical reasoning assistant (Databricks App) for longitudinal patient fitness assessment and health deterioration detection. The agent is tested and evaluated with MLflow.

The whole pipeline is orchestrated as a **Databricks Job** created and triggered from the `1.End-to-End-Pipeline` notebook, so every run is tracked in the Jobs UI (status, task graph, run history).

## Project structure

| Path | Purpose |
| --- | --- |
| `0.Environment-Setup` | One-time setup: creates the UC catalog, schemas, and volume, and seeds the volume with the bundled FHIR files |
| `1.End-to-End-Pipeline` | Step 1 creates/updates the Databricks Job; Step 2 triggers a run and monitors it |
| `2.Data-Ingestion-Raw-to-Bronze` | Ingests FHIR ndjson.gz files from the UC volume into Bronze tables |
| `3.Bronze-EDA-Data-Exploration` | Exploratory analysis of the Bronze layer |
| `4.Bronze-to-Silver-Transformation` | Cleans and conforms Bronze data into Silver tables |
| `5.Silver-to-Gold-Aggregation` | Builds Gold, analysis-ready patient-level aggregates |
| `6.Agent-App-Create-and-Deploy` | Creates the AI Gateway model service and deploys the `clinfit-agent` Databricks App |
| `7.Agent-Prompt-Testing` | Runs test prompts against the deployed agent |
| `8.Agent-Evaluation` | Evaluates agent quality with MLflow |
| `clinfit-agent/` | App source: `agent.py`, `ehr_tools.py`, `server.py`, `chat.html`, `app.yaml`, `databricks.yml` |
| `config/config.yaml` | Central configuration (catalog, schemas, app, model service, job name) |
| `setup/setup.py` | `init()` helper: loads config, creates widgets, injects variables into notebooks |
| `setup/requirements.txt` | Python dependencies for the notebooks |
| `dataset/fhir/` | Bundled MIMIC-IV demo FHIR files (seeded into the volume automatically) |
| `images/` | Project images |

## Job task graph

The job `clinfit-agent-end-to-end-pipeline` contains 7 notebook tasks:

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

## Getting started

1. **Configure** - review `config/config.yaml` (catalog `healthcare`, schemas `mimic_iv_raw/bronze/silver/gold`, app name, model service, job name). Defaults work in a fresh workspace.
2. **Set up the environment (once per workspace)** - run `0.Environment-Setup`. Keep `DROP_EXISTING = False` for safe re-runs; `True` drops and recreates everything (destructive).
3. **Create the job** - in `1.End-to-End-Pipeline`, run Step 1 (*Create Job via SDK*). If the job already exists, its settings are reset to the latest definition. Re-run after changing any task.
4. **Run the job** - run Step 2 (*Trigger and Monitor Job Run*). It starts a job run (or attaches to an active one), prints the run URL, and polls task status until completion. Set `WAIT_FOR_COMPLETION = False` to trigger and return immediately.
5. **Monitor** - open the printed run URL, or go to **Jobs & Pipelines** and select `clinfit-agent-end-to-end-pipeline`. To rerun only failed tasks, use **Repair run** on the failed run.

Steps 1 and 2 must be run in order in the same session: Step 2 reuses `ws` and `JOB_NAME` from Step 1.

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

* **No runs visible in the Jobs UI** - creating the job does not run it; use Step 2 or **Run now** in the Jobs UI.
* **`Unable to access the notebook ...`** - a task's notebook path does not match the notebook name; fix it in Step 1 and re-run Step 1 to reset the job.
* **`NameError: JobTaskSettings`** - use `Task` and `JobSettings` from `databricks.sdk.service.jobs`.
* **`NameError: ws` / `JOB_NAME` in Step 2** - run Step 1 first in the same session.

## Data

Uses the publicly available MIMIC-IV demo dataset in FHIR format. Use is subject to the dataset's PhysioNet license terms.
