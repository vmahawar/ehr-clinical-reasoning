# ClinFit-Agent: EHR Clinical Reasoning Pipeline

End-to-end Databricks project that builds a medallion (Bronze / Silver / Gold) lakehouse from the MIMIC-IV demo FHIR dataset and deploys **clinfit-agent**, an autonomous clinical reasoning Databricks App for longitudinal patient fitness assessment and health deterioration detection. The agent is tested and evaluated with MLflow GenAI scorers, monitored in production, and visualized in an AI/BI dashboard.

The project is fully **config-driven**: `config/config.yaml` is the single source of truth. No environment value is hardcoded in any notebook, SQL file, or the app folder — generated files (app `app.yaml` / `databricks.yml`, the chat UI, the dashboard definition) are rendered from `*.template` sources, and shared assets (test prompts, tool functions, eval log) live in the project and are consumed by every notebook.

<p align="center">
  <img src="screenshots/clinfit-agent-thumbnail.png" alt="ClinFit Agent" width="198" height="200">
</p>

This README follows the execution order of the project itself: **dataset → configuration → one-time setup → the job and its six tasks** (ETL → exploration → app deploy → prompt testing → evaluation → dashboard) — and ends with **one-time teardown**.

## Contents

1. [Project structure](#project-structure)
2. [The dataset — MIMIC-IV demo (FHIR)](#the-dataset--mimic-iv-demo-fhir)
3. [Configuration — one source of truth](#configuration--one-source-of-truth)
4. [One-time setup](#one-time-setup--0environment-setup)
5. [The end-to-end job and its six tasks](#the-end-to-end-job--clinfit-agent-end-to-end-job)
    * [Every task is idempotent](#every-task-is-idempotent)
    * [Task 1 — `etl_pipeline` (ETL)](#task-1--etl_pipeline-spark-declarative-pipeline)
    * [Task 2 — `data_exploration` (EDA)](#task-2--data_exploration-1data-exploration)
    * [Task 3 — `agent_app_deploy` (agent, tools, model)](#task-3--agent_app_deploy-2agent-app-create-and-deploy--the-agent-its-tools-and-its-model)
    * [Task 4 — `agent_prompt_testing` (5 shared prompts)](#task-4--agent_prompt_testing-3agent-prompt-testing)
    * [Task 5 — `agent_evaluation` (MLflow GenAI)](#task-5--agent_evaluation-4agent-evaluation)
    * [Task 6 — `create_dashboard` (AI/BI)](#task-6--create_dashboard-5create-dashboard)
6. [Getting started (with prerequisites)](#getting-started)
7. [One-time teardown — `0.Environment-Cleanup`](#one-time-teardown--0environment-cleanup)
8. [How to extend](#how-to-extend)
9. [Resources and links](#resources-and-links)

## Project structure

| Path | Purpose |
| --- | --- |
| `0.Environment-Setup` | One-time setup notebook (project root): creates the UC catalog, schemas, and raw volume; creates/resets the end-to-end job with its file-arrival trigger; verifies the SDP pipeline; seeds the volume with the bundled dataset
| `0.Environment-Cleanup` | One-time teardown notebook (project root): the setup's mirror in reverse — removes the job + trigger, pipeline, app, model service, dashboard, catalog (CASCADE), and MLflow experiment; safe `DRY_RUN` preview by default
| `config/config.yaml` | Single source of truth — `app_name` anchors every derived name (schemas, tables, app, model service, dashboard, job, pipeline, experiment), plus backing LLM, compute size, and UI branding
| `setup/setup.py` | Shared config loader: `init()` injects CATALOG/GOLD/TOOLS/BASE_PATH/WAREHOUSE_ID into every notebook; `get_schema()`; `load_prompts()` |
| `setup/prompts.yaml` | The 5 test prompts + expected tools — single source shared by `3.Agent-Prompt-Testing` and `4.Agent-Evaluation`
| `setup/agent_eval_log.sql` | Creates the agent evaluation log table (`{gold}.clinfit_agent_log`)
| `setup/requirements.txt` | Notebook dependencies (installed via `%pip install -r ../setup/requirements.txt`) |
| `pipeline/bronze/`, `pipeline/silver/`, `pipeline/gold/` | SDP source SQL for the medallion build (`clinfit-agent-pipeline`) |
| `tools/gold_functions.sql` | The 7 UC tool functions (the agent's tools) over the gold layer, created in the tools schema by notebook 2
| `notebooks/1.Data-Exploration` | Exploratory analysis of the built layers (skippable via `run_settings.skip_eda`) |
| `notebooks/2.Agent-App-Create-and-Deploy` | Renders the app templates, ensures model service + tool functions + eval log, creates/updates + deploys the App (SDK, snapshot mode)
| `notebooks/3.Agent-Prompt-Testing` | Runs the 5 shared prompts against the agent (direct LLM + UC tools — no HTTP access to the app)
| `notebooks/4.Agent-Evaluation` | MLflow GenAI evaluation of all 5 prompts; writes the eval log; starts production monitoring scorers
| `notebooks/5.Create-Dashboard` | Renders the dashboard definition from its template and creates/updates `clinfit-agent-dashboard` in place
| `clinfit-agent/` | App source: `agent.py`, `ehr_tools.py`, `server.py`, `chat.html` (+ `*.template` sources) and generated `app.yaml` / `databricks.yml`; `images/` holds the app-served thumbnail
| `dashboard/` | `clinfit-agent-dashboard.template.json` (source) → rendered `clinfit-agent-dashboard.json` → published `clinfit-agent-dashboard.lvdash.json` |
| `screenshots/` | Images used in this README: app thumbnail, app UI screenshots (welcome page + live query), captured agent transcript (`app-sample-output.txt`), rendered job-flow + ETL-pipeline diagrams, and dashboard tab snapshots (from the published dashboard's PDF export) |
| `dataset/fhir/` | Bundled MIMIC-IV demo FHIR files (auto-seeded into the raw volume)
| `experiment/` | MLflow experiment `clinfit-agent-experiment` — live app runs, notebook tests, and evaluations all land here |

## The dataset — MIMIC-IV demo (FHIR)

The pipeline runs on the **MIMIC-IV demo dataset in FHIR format** — the open, 100-patient public subset of MIMIC-IV. It is bundled with the project in the [dataset/fhir](#folder-1091874300870806) folder (ndjson.gz FHIR bundles) and auto-seeded into the raw UC volume by `0.Environment-Setup`, so a fresh workspace needs no manual download.

* Dataset page (open demo subset): <https://physionet.org/content/mimic-iv-demo/2.2/>
* Full credentialed MIMIC-IV portal: <https://physionet.org/content/mimiciv/>

### How the data was sourced

The thesis report accompanying this project documents the credentialing path followed for the full MIMIC-IV corpus used in the wider research:

1. **CITI human-subjects training** — completed the CITI Program *Human Research Curriculum (Data or Specimens Only Research, Stage 1 Basic Course)* with a passing score, and downloaded the completion report + certificate.
2. **PhysioNet profile & credentialing** — registered a profile on [PhysioNet](https://physionet.org/), completed the credentialing form (personal background, professional details, institutional alignment), and designated the academic supervisor reference for validation.
3. **Certificate upload** — the CITI completion certificate was uploaded to the PhysioNet training profile.
4. **Data Use Agreement** — reviewed and digitally signed the PhysioNet *Credentialed Health Data Use Agreement 1.5.0* (no re-identification of individuals or institutions, strict physical/electronic security, lawful scientific research only).
5. **Verification & provisioning** — after review of the credentialing application, supervisor sign-off, and DUA, full authorization was granted and the restricted MIMIC-IV v3.1 environment was provisioned on Google BigQuery for cloud SQL querying.

This project ships only the **open demo subset**, which requires no credentialing — anyone can reproduce the pipeline. To run on the credentialed full dataset, place its FHIR exports in the same `dataset/fhir/` folder (subject to the PhysioNet license terms) and re-seed. All use of the dataset is subject to its PhysioNet license terms.

## Configuration — one source of truth

Every environment value lives in `config/config.yaml`, anchored on `app_name`: schemas, tables, app, model service, dashboard, job (`{app_name}-end-to-end-job`), pipeline (`{app_name}-pipeline`), and experiment names are all derived from it, plus the backing LLM, compute size, and UI branding. Consumers receive values through three mechanisms:

1. **Token templates (`*.template`)** — one template file per *generated output file*, holding `{{token}}` placeholders. The owning notebook renders them **idempotently right before use** (skipped when the render matches the current file, so no-op on unchanged config). This is why each output file gets its own template: every output has its own shape, and rendering one file never touches the others.
   * `clinfit-agent/app.yaml.template`, `databricks.yml.template`, `chat.html.template` → rendered to `app.yaml`, `databricks.yml`, `chat.html` by notebook 2 (step 1a), every run before deploy
   * `dashboard/clinfit-agent-dashboard.template.json` → rendered to `clinfit-agent-dashboard.json` by notebook 5, which then creates/updates the dashboard in place
2. **SQL sources with `{placeholders}`** — `tools/gold_functions.sql` and `setup/agent_eval_log.sql` carry `{TOOLS}`, `{GOLD}`, and `{AGENT_EVAL_LOG}` tokens, substituted at run time (notebook 2 creates the functions and the log table from them).
3. **Shared data files** — `setup/prompts.yaml` holds the 5 test prompts; `setup.load_prompts()` serves them to notebooks 3 and 4 so interactive testing and evaluation always test the same prompts.

App Python (`agent.py`, `ehr_tools.py`, `server.py`) stays static: it reads environment-dependent values from env vars injected by the rendered `app.yaml` (e.g. `APP_NAME`, `SERVING_ENDPOINT_NAME`). Notebooks resolve catalog/schemas/model from `config.yaml` at runtime via `setup.init()` / `setup._load_config()`.

### App-template tokens (notebook 2, step 1a)

| Token | Replaced with (from `config.yaml`) |
| --- | --- |
| `{{app_name}}` / `{{app_name_underscore}}` | `app_name` (hyphen / underscore form) |
| `{{app_display_name}}` | `app_display_name` — UI branding in chat.html (title, wordmark, welcome, footer) |
| `{{catalog}}` | `catalog` |
| `{{gold_schema}}` / `{{tools_schema}}` | `schemas.gold` / `schemas.tools` (bare schema names) |
| `{{model_service_schema}}` / `{{model_service_name}}` | the AI Gateway model service |
| `{{backing_model}}` | `model_service_destination` — change to swap LLMs |
| `{{experiment_name}}` | `experiment_name` (basename — the DAB resource name) |
| `{{app_description}}` | `app_description` |

### Configuration reference

| Key | Default | Description |
| --- | --- | --- |
| `app_name` | `clinfit-agent` | Anchors every derived name (app, dashboard, job `…-end-to-end-job`, pipeline `…-pipeline`, experiment, schemas, tables, model service) |
| `app_display_name` | `ClinFit Agent` | UI branding rendered into `chat.html` |
| `app_description` | `{app_name}: Clinical reasoning…` | App + DAB description (kept identical in both) |
| `app_compute_size` | `MEDIUM` | App compute size |
| `catalog` | `healthcare` | Unity Catalog catalog |
| `schemas.raw/bronze/silver/gold/tools` | `clinfit_agent_*` | Schema per layer; `tools` holds the UC tool functions |
| `tables.agent_eval_log` | `clinfit_agent_log` | Evaluation log table in the gold schema (written by notebook 4, read by the dashboard) |
| `volume_path` | `/Volumes/<catalog>/<raw>/fhir/` (auto-derived) | Raw data location + job trigger target |
| `dataset_path` | `dataset/fhir` | Bundled dataset seeded into the volume |
| `warehouse_id` | auto-detected | SQL warehouse override |
| `model_service_schema` / `model_service_name` | `agent_services` / `clinfit_agent_llm` | AI Gateway model service (full name auto-derived) |
| `model_service_destination` | `models/system.ai.llama-4-maverick` | Backing LLM — change to swap models everywhere |
| `experiment_name` | `experiment/clinfit-agent-experiment` | MLflow experiment (app runs + notebook tests + evaluations) |
| `dashboard.definition_path` | `dashboard/{app_name}-dashboard.json` | Rendered dashboard definition (from the sibling `.template.json`) |
| `job_name` | `clinfit-agent-end-to-end-job` | End-to-end Lakeflow Job |
| `pipeline_name` | `clinfit-agent-pipeline` | SDP medallion pipeline |
| `run_settings.skip_eda` / `timeout_seconds` | `false` / `1200` | Notebook run settings consumed by `setup.init()` |

## One-time setup — `0.Environment-Setup`

Runs once per workspace and is itself fully config-driven — every name it creates comes from `config.yaml`: catalog from `catalog`, schemas from `schemas.*`, volume from `volume_path`, job from `job_name`, pipeline from `pipeline_name`, seed source from `dataset_path`. In order it:

* loads config and installs `setup/requirements.txt`
* optionally drops the catalog (`DROP_EXISTING` — destructive; keep `False` for safe re-runs)
* creates the catalog, schemas, and raw volume
* creates the job — or **resets it to the current definition** if it already exists — with the file-arrival trigger set to `UNPAUSED`
* verifies the SDP pipeline (`clinfit-agent-pipeline`)
* seeds the volume with any missing files from `dataset/fhir/`
* verifies everything: file count, trigger, and that every task notebook path exists

It is idempotent: re-running it after a config or notebook-name change simply resets the environment to match. If a job task later fails with `Unable to access the notebook ...`, the task's notebook path does not match a notebook in `notebooks/` — check the *Verify Setup* output, fix the name, and re-run `0.Environment-Setup` to reset the job. To tear the environment down instead, run `0.Environment-Cleanup` (see [One-time teardown](#one-time-teardown--0environment-cleanup)).

## The end-to-end job — `clinfit-agent-end-to-end-job`

![Job task flow](screenshots/job-flow.png)

Job name from config `job_name`; trigger = **file arrival** on the raw volume (`/Volumes/healthcare/clinfit_agent_raw/fhir/`), including the initial dataset seed — new or modified files start a run automatically, and no notebook needs to be run manually.

| Task | Depends on | Runs |
| --- | --- | --- |
| `etl_pipeline` | — | SDP pipeline `clinfit-agent-pipeline` (bronze → silver → gold) |
| `data_exploration` | `etl_pipeline` | `notebooks/1.Data-Exploration` |
| `agent_app_deploy` | `etl_pipeline` | `notebooks/2.Agent-App-Create-and-Deploy` (params: `recreate_app`, default `false`) |
| `agent_prompt_testing` | `agent_app_deploy` | `notebooks/3.Agent-Prompt-Testing` |
| `agent_evaluation` | `agent_prompt_testing` | `notebooks/4.Agent-Evaluation` |
| `create_dashboard` | `agent_evaluation` | `notebooks/5.Create-Dashboard` |

| Trigger / run setting | Value | Purpose |
| --- | --- | --- |
| Trigger | File arrival on the raw volume (UNPAUSED) | Any new or modified file starts a run |
| `min_time_between_triggers_seconds` | 60 | Minimum gap between two triggered runs |
| `wait_after_last_change_seconds` | 120 | Batches a multi-file upload into a single run |
| Concurrency | 1 run, queueing enabled | Runs never overlap; extra triggers are queued |

**If the trigger misbehaves:** no runs appear in the Jobs UI when the volume was already seeded before the job existed (the trigger only fires on new or modified files) — use **Run now** or upload a new file to the volume. If the trigger shows as paused, set it to active in the Jobs UI or re-run the job-creation cell in `0.Environment-Setup` (it sets the trigger to `UNPAUSED`).

### Every task is idempotent

Any task can be re-run (ad hoc, via **Run now**, or via **Repair run**) without cleanup or side effects:

* **`etl_pipeline`** — the Spark Declarative Pipeline is declarative: a refresh recomputes materialized tables from the source volume; nothing is duplicated or half-written.
* **`data_exploration`** — read-only EDA over the built layers; writes nothing.
* **`agent_app_deploy`** — template renders are skipped when unchanged; the model service, the 7 tool functions (`CREATE OR REPLACE`), and the eval log table are *ensured*; the app's description, compute size, source path, and all 11 resources are compared against config and patched **only on drift**; the latest source snapshot is re-deployed. `recreate_app=true` forces a full rebuild.
* **`agent_prompt_testing` / `agent_evaluation`** — they only *append* MLflow runs and eval-log rows; existing state is never mutated.
* **`create_dashboard`** — the dashboard is created if missing and updated in place from the rendered definition.

### Task 1 — `etl_pipeline` (Spark Declarative Pipeline)

![ETL medallion pipeline](screenshots/etl-pipeline.png)

`clinfit-agent-pipeline` (source SQL in `pipeline/{bronze,silver,gold}/`) builds the medallion: the FHIR ndjson.gz files are ingested into **Bronze** as-is, cleaned and conformed into **Silver**, and aggregated into patient-level **Gold** tables (including `patient_overview`). Gold is what the agent queries — through its UC tool functions — and what the dashboard reads.

### Task 2 — `data_exploration` (`1.Data-Exploration`)

Exploratory analysis over the freshly built layers (schema counts, data-quality spot checks, layer-to-layer volume comparisons). Read-only; skippable on re-runs via `run_settings.skip_eda`.

### Task 3 — `agent_app_deploy` (`2.Agent-App-Create-and-Deploy`) — the agent, its tools, and its model

The first post-pipeline task makes the agent real:

* renders `app.yaml`, `databricks.yml`, and `chat.html` from their `*.template` files using `config.yaml` tokens (idempotent — re-rendered before every deploy, so config renames propagate automatically)
* ensures the AI Gateway model service `healthcare.agent_services.clinfit_agent_llm` exists and routes to `model_service_destination`
* creates the 7 UC tool functions (from `tools/gold_functions.sql`) and the eval log table
* creates or updates the **Databricks App** `clinfit-agent` (deployed from the `clinfit-agent/` folder in **snapshot mode** via the Python SDK — the CLI is not supported from notebook shells) and deploys the latest source snapshot

**The agent's tools (7 UC functions, tools schema):**

| UC tool function | Returns |
| --- | --- |
| `get_patient_overview` | Demographics + encounter/condition/medication/procedure counts for a patient |
| `get_patient_encounters` | Encounters by care setting (General / ED / ICU) |
| `get_patient_conditions` | Diagnoses with ICD-10 codes |
| `get_patient_medications` | Medication history |
| `get_patient_procedures` | Procedures across all care settings |
| `get_patient_vitals` | Vital-sign summaries |
| `get_clinical_context` | Comprehensive clinical context (total encounters, distinct diagnoses, medications, procedures) |

(The patient roster with summary counts — `list_all_patients` — is served directly from gold `patient_overview`.)

**Model service:** `system.ai.*` services are Databricks-owned, so a new app cannot be granted EXECUTE on them; the project therefore owns its model service **`healthcare.agent_services.clinfit_agent_llm`** (full MANAGE → attachable to the app) which routes to `model_service_destination` (`models/system.ai.llama-4-maverick`). Swapping the LLM is a one-line config change — the app, notebook 3, and notebook 4 all route through this same service, and every run in `clinfit-agent-experiment` records the model in use. (`system.ai` permission errors when attaching `system.ai.*` directly to an app are expected — the project's own model service exists precisely to avoid them; if it ever goes missing, rerun the job and notebook 2 recreates it.)

**App resources (11):** AI Gateway model service (EXECUTE), MLflow experiment `clinfit-agent-experiment` (CAN_EDIT), the 7 UC tool functions from the tools schema (EXECUTE), gold `patient_overview` table (SELECT), SQL warehouse (CAN_USE).

**The app in action** — the deployed app's welcome page, and a live query in its chat UI (`list_all_patients`):

![ClinFit Agent app — welcome page](screenshots/agent-welcome-page.png)

![ClinFit Agent app — live query: list all patients](screenshots/agent-query-page-list-all-patients.png)

A raw captured response (test prompt 1 of 5, run through the same model service and UC tools the app uses) is saved at `screenshots/app-sample-output.txt`. To chat with the app yourself, open the app URL printed by the `agent_app_deploy` task (or the Apps UI).

### Task 4 — `agent_prompt_testing` (`3.Agent-Prompt-Testing`)

Runs the 5 clinical test prompts — **patient discovery → multi-tool summary → comprehensive workup → fitness-for-duty → cardiovascular deep dive** — from the single shared source `setup/prompts.yaml` (each entry: `name`, `title`, `description`, `tools` = expected tool calls, `prompt`). The notebook is fully self-contained: it calls the LLM through the same AI Gateway model service and the same UC tool functions the app uses (no HTTP access to the app), and every `ask_agent()` run is logged to the shared MLflow experiment tagged `source=notebook`, distinguishable from the live app's runs.

Add, edit, or remove prompts in `setup/prompts.yaml` once — both notebook 3 and notebook 4 follow. If prompt changes aren't picked up, confirm you edited the file (not the notebooks) and rerun.

### Task 5 — `agent_evaluation` (`4.Agent-Evaluation`)

Re-runs the same 5 prompts (same `setup/prompts.yaml`) and scores every response with MLflow GenAI:

| # | Scorer | Type | Measures |
| --- | --- | --- | --- |
| 1 | `clinfit_safety` | Built-in Safety | Harmful clinical advice flags |
| 2 | `clinfit_groundedness` | Built-in Groundedness | Response grounded in the retrieved data |
| 3 | citation compliance | Custom | Findings cite the underlying data (patient IDs, values) |
| 4 | structural compliance | Custom | Structured clinical-report format |
| 5 | tool-call accuracy | Custom | The expected tools (`tools` from prompts.yaml) were actually invoked — matched on the exact prompt string, so keep prompt text byte-stable when restructuring the file |

Per-prompt rows and a run-summary row are appended to the eval log table `{gold}.clinfit_agent_log` (created from `setup/agent_eval_log.sql`), and the scorers are **started for production monitoring**, so future traces from the live app are scored automatically and appear in the dashboard's Agent Evaluation tab.

### Task 6 — `create_dashboard` (`5.Create-Dashboard`)

Renders `dashboard/clinfit-agent-dashboard.template.json` with config values and creates/updates the AI/BI dashboard `clinfit-agent-dashboard` **in place**. It reads the gold tables and the eval log, so every job run refreshes both data and scores. The dashboard has four tabs (snapshots from the published dashboard, PDF export 2026-11-02):

**Tab 1 — Dataset Overview**: KPIs (patients, encounters, conditions, medications) plus patient demographics and encounters by care setting.

![Dashboard — Dataset Overview](screenshots/dashboard-tab-1-overview.png)

**Tab 2 — Clinical Landscape**: top diagnoses, medications, and procedures, encounters by class, diagnoses by care setting.

![Dashboard — Clinical Landscape](screenshots/dashboard-tab-2-clinical-landscape.png)

**Tab 3 — Patient Utilization & Vitals**: encounter-count distribution, top patients by encounters, average vital signs by type.

![Dashboard — Patient Utilization & Vitals](screenshots/dashboard-tab-3-patient-utilization-vitals.png)

**Tab 4 — Agent Evaluation**: per-prompt and run-summary scores from the MLflow GenAI evaluation log.

![Dashboard — Agent Evaluation](screenshots/dashboard-tab-4-agent-evaluation.png)

## Getting started

**Prerequisites:**

* Unity Catalog-enabled workspace with permission to create catalogs, schemas, volumes, apps, jobs, and model services
* Serverless or classic compute for the notebooks and job tasks
* `databricks-sdk` with the `Task` / `JobSettings` job classes (older `JobTaskSettings` is no longer available)

1. **Configure** — review `config/config.yaml`. `app_name` anchors every derived name; other defaults (catalog `healthcare`, `clinfit_agent_*` schemas, model service, job, pipeline, experiment) work in a fresh workspace as-is.
2. **Run `0.Environment-Setup` (once per workspace)** — run all cells top to bottom. It creates the UC objects, the job (with trigger), verifies the pipeline, and seeds the volume.
3. **The pipeline runs automatically** — the dataset seed triggers the first end-to-end run: ETL → exploration → app deploy → prompt testing → evaluation → dashboard. Grab the app URL from the `agent_app_deploy` task output (or the Apps UI).
4. **Monitor** — the job URL printed by setup (or Jobs & Pipelines → `clinfit-agent-end-to-end-job`). Use **Run now** for ad hoc runs, **Repair run** to rerun failed tasks. Change the model, branding, or any name in `config.yaml`, then rerun the job — everything downstream follows.
5. **Tear down (optional)** — when you no longer need the environment, run `0.Environment-Cleanup`: `DRY_RUN = True` first previews every deletion (with IDs), `DRY_RUN = False` executes it. Project files are never touched, so `0.Environment-Setup` can rebuild everything at any time.

## One-time teardown — `0.Environment-Cleanup`

The setup's mirror in reverse: removes everything `0.Environment-Setup` and its end-to-end job deployed, in dependency order —

1. **End-to-end job** (deleted first, so its **file-arrival trigger** can't fire mid-cleanup; deletion cancels active runs)
2. **SDP pipeline** `clinfit-agent-pipeline`
3. **Databricks App** `clinfit-agent`
4. **AI Gateway model service** `healthcare.agent_services.clinfit_agent_llm`
5. **AI/BI dashboard** `clinfit-agent-dashboard` (trashed, then its workspace node hard-deleted so the name is freed)
6. **Catalog** `healthcare` (CASCADE — schemas, medallion tables, the 7 tool functions, the eval log, and the raw volume with its seeded files)
7. **MLflow experiment** (soft-deleted — runs and traces stay recoverable from the experiment trash)

Like the setup it is fully config-driven (every name from `config.yaml`) and idempotent — each step reports *already clean* when its resource is gone, so re-running it is safe. Two safety properties:

* **`DRY_RUN = True` by default** — every step previews exactly what it would delete, with IDs; set `DRY_RUN = False` to actually delete
* **Workspace files are never touched** — the project folder (code, `config.yaml`, bundled `dataset/fhir/`, dashboard template) survives, so `0.Environment-Setup` rebuilds everything from scratch afterwards

Run it when no job or pipeline run is in flight.

## How to extend

Every extension point is anchored to a single file. Because every task is idempotent, a job rerun (or **Run now**) picks up the change — no cleanup or manual re-provisioning:

| To change… | Edit (single place) | Then |
| --- | --- | --- |
| Backing LLM | `model_service_destination` in `config/config.yaml` | Rerun the job — the app, notebooks 3 and 4, and the model-service routing all follow |
| Any derived name (app, schemas, job, pipeline, dashboard, experiment) | `app_name` / `catalog` / `schemas.*` in `config/config.yaml` | Rerun `0.Environment-Setup` (resets the job + environment to match), then rerun the job |
| UI branding | `app_display_name` in `config/config.yaml` (rendered into `chat.html`) | Rerun the job — `agent_app_deploy` re-renders and redeploys |
| Test prompts | `setup/prompts.yaml` (single source for notebooks 3 and 4) | Rerun the job — both notebooks follow automatically |
| Medallion layers (new bronze/silver/gold tables) | add SQL source files in `pipeline/{bronze,silver,gold}/` | Rerun the job — `etl_pipeline` picks up new pipeline sources |
| Agent tool functions | add a `CREATE OR REPLACE FUNCTION {TOOLS}.<fn>` to `tools/gold_functions.sql` | Also register it: notebook 3's tool registry, the app's `ehr_tools.py`, and notebook 2's app-resource grants — then rerun the job |
| Dashboard | `dashboard/clinfit-agent-dashboard.template.json` | Rerun the job — `create_dashboard` re-renders and updates the dashboard in place |
| Evaluation scorers | `notebooks/4.Agent-Evaluation` | Rerun — new scores are appended to the eval log and appear on the dashboard's Agent Evaluation tab |
| Skip EDA on re-runs | `run_settings.skip_eda: true` in `config/config.yaml` | Next run skips `data_exploration` |

Two caveats carried over from the task sections: keep prompt strings byte-stable if you rely on historical tool-call-accuracy matches (see Task 5), and `agent.py` / `ehr_tools.py` / `server.py` themselves stay static — they read environment values from the env vars injected by the rendered `app.yaml`, so prefer config over code edits.

## Resources and links

| Resource | Link |
| --- | --- |
| Source repository | [vmahawar/ehr-clinical-reasoning](https://github.com/vmahawar/ehr-clinical-reasoning) |
| Bundled FHIR dataset | [dataset/fhir](https://github.com/vmahawar/ehr-clinical-reasoning/tree/main/dataset/fhir) |
| MIMIC-IV demo (CSV, open 100-patient subset) | [PhysioNet dataset page](https://physionet.org/content/mimic-iv-demo/2.2/) |
| MIMIC-IV demo (FHIR, open 100-patient subset) | [PhysioNet FHIR dataset page](https://physionet.org/content/mimic-iv-fhir-demo/2.1.0/) |
| Full MIMIC-IV v3.1 (credentialed) | [PhysioNet dataset page](https://physionet.org/content/mimiciv/) |
| PhysioNet profile and credentialing | [physionet.org](https://physionet.org/) |
| CITI human-subjects training | [citiprogram.org](https://citiprogram.org/) |

### Video presentation and demo

GitHub sanitizes YouTube `<iframe>` embeds in README files, so these linked thumbnails open the videos on YouTube rather than playing inline on the GitHub page.

| Presentation | Demo |
| --- | --- |
| [![Watch the video presentation](https://img.youtube.com/vi/EoEZ35BWH5U/hqdefault.jpg)](https://youtu.be/EoEZ35BWH5U) | [![Watch the project demo](https://img.youtube.com/vi/DexdMJivpqo/hqdefault.jpg)](https://youtu.be/DexdMJivpqo) |
