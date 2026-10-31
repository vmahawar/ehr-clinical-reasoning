# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Environment Setup
# MAGIC %md
# MAGIC # Environment Setup
# MAGIC
# MAGIC Run once per workspace: creates the Unity Catalog catalog, schemas, and UC volume from `config.yaml`, creates the UC **tool functions** (the agent app's tools, from `tools/gold_functions.sql`, in the dedicated `clinfit_agent_tools` schema) and the **evaluation log table** (`setup/agent_eval_log.sql`), creates the **Spark Declarative Pipeline** (medallion bronze → silver → gold from `pipeline/{bronze,silver,gold}`), creates the end-to-end **Databricks Job** with a **file arrival trigger** on the volume, and then seeds the volume with the MIMIC-IV demo FHIR files bundled in `dataset/fhir/`.
# MAGIC
# MAGIC **The dataset travels with the code** — no manual upload, so the project is fully portable across workspaces (e.g. Academy). **No manual pipeline trigger is needed:** whenever new files land in the volume (including the initial seed, since the job trigger is created first), the job runs automatically. Monitor runs in the Jobs UI.

# COMMAND ----------

# DBTITLE 1,Setup
# MAGIC %md
# MAGIC ## Setup (run once per workspace)
# MAGIC
# MAGIC Creates the Unity Catalog catalog, schemas, and UC volume from `config.yaml`, then
# MAGIC seeds the volume with the MIMIC-IV demo FHIR files bundled in `dataset/fhir/` —
# MAGIC no manual upload step, so the project is fully portable across workspaces.
# MAGIC Set `DROP_EXISTING = True` to wipe and recreate everything (destructive — drops all tables).
# MAGIC Leave `DROP_EXISTING = False` to create only what's missing (safe for re-runs).

# COMMAND ----------

# DBTITLE 1,Load Config
# ── Load config ───────────────────────────────────────────
%pip install -r setup/requirements.txt -q
import sys, importlib
sys.path.insert(0, "setup")
if 'setup' in sys.modules:
    importlib.reload(sys.modules['setup'])
from setup import init
init()  # Injects CATALOG, BRONZE_SCHEMA, SILVER_SCHEMA, GOLD_SCHEMA, VOLUME_PATH, etc.

print(f"Catalog: {CATALOG}")
print(f"Schemas (bronze/silver/gold): {BRONZE_SCHEMA} / {SILVER_SCHEMA} / {GOLD_SCHEMA}")
print(f"Volume: {VOLUME_PATH}")
print(f"Dataset: {DATASET_PATH}")
print(f"Warehouse ID: {WAREHOUSE_ID}")

# COMMAND ----------

# DBTITLE 1,Drop Catalog (Optional)
# ── Drop catalog (optional, destructive) ──────────────────
# Set to True ONLY when you want to wipe everything and start fresh.
DROP_EXISTING = True

if DROP_EXISTING:
    print(f"Dropping catalog: {CATALOG} (CASCADE drops all schemas and tables)...")
    spark.sql(f"DROP CATALOG IF EXISTS {CATALOG} CASCADE")
    print("Catalog dropped.")
else:
    print(f"DROP_EXISTING=False — skipping destructive drop. Will create only what's missing.")

# COMMAND ----------

# DBTITLE 1,Create Catalog
# ── Create catalog ────────────────────────────────────────
print(f"Creating catalog: {CATALOG} (if not exists)...")
spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
print("Catalog ready.")

# COMMAND ----------

# DBTITLE 1,Create Schemas
# ── Create all schemas from config ─────────────────────────
schemas = cfg["schemas"]

for layer, schema_name in schemas.items():
    fqsn = f"{CATALOG}.{schema_name}"
    print(f"Creating schema: {fqsn}...")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {fqsn}")
    print(f"  ✓ {fqsn}")

print(f"\nAll {len(schemas)} schemas ready.")

# COMMAND ----------

# DBTITLE 1,Create Tool Functions & Eval Log
# MAGIC %md
# MAGIC ## Create UC Tool Functions & Evaluation Log
# MAGIC
# MAGIC Runs two SQL files owned OUTSIDE the Spark Declarative Pipeline (it cannot create UC functions or own an append-only log table):
# MAGIC
# MAGIC * `tools/gold_functions.sql` — the 7 UC functions that are the ClinFit-Agent app's tools (also used by prompt testing and evaluation), created in the dedicated **tools schema** (`clinfit_agent_tools`); they read the gold tables
# MAGIC * `setup/agent_eval_log.sql` — the append-only evaluation log table (gold schema) read by the dashboard's Agent Evaluation page
# MAGIC
# MAGIC Both are idempotent (`CREATE OR REPLACE` / `IF NOT EXISTS`) — safe on re-runs. Placeholders (`{TOOLS}`, `{GOLD}`, `{AGENT_EVAL_LOG}`) are substituted from `config.yaml`, so the SQL files carry no environment specifics.
# MAGIC
# MAGIC The functions read the gold tables, so on a fresh run (`DROP_EXISTING=True`, gold layer not yet built) this cell creates only the evaluation log table and skips the functions — the job's `agent_app_deploy` task (2.Agent-App-Create-and-Deploy) creates them right after `etl_pipeline` completes, before the tasks that use them.

# COMMAND ----------

# DBTITLE 1,Create Tool Functions & Eval Log
# ── Create UC tool functions + evaluation log table ────────
# SDP cannot create UC functions or own an append-only table, so these two
# SQL files are executed directly here. {TOOLS} / {GOLD} / {AGENT_EVAL_LOG}
# placeholders are substituted from config.yaml — the SQL carries no
# environment specifics.
import os

def run_setup_sql(rel_path, label):
    """Execute a setup SQL file with {TOOLS}/{GOLD}/{AGENT_EVAL_LOG} substituted."""
    path = os.path.join(PROJECT_ROOT, rel_path)
    if not os.path.exists(path):
        raise FileNotFoundError(f"{label} SQL file not found: {path}")
    with open(path) as f:
        sql = f.read()
    for token, value in (("{TOOLS}", TOOLS), ("{GOLD}", GOLD), ("{AGENT_EVAL_LOG}", AGENT_EVAL_LOG)):
        sql = sql.replace(token, value)
    # 1. Drop full-line comments first — they may contain ';' and
    #    apostrophes that would confuse the splitter below.
    # 2. Split on ';' EXCEPT inside single-quoted string literals
    #    (e.g. COMMENT '...; ...' in agent_eval_log.sql).
    body_sql = "\n".join(
        line for line in sql.splitlines() if not line.lstrip().startswith("--")
    )
    statements, buf, in_str = [], [], False
    for ch in body_sql:
        if ch == "'":
            in_str = not in_str
            buf.append(ch)
        elif ch == ";" and not in_str:
            statements.append("".join(buf))
            buf = []
        else:
            buf.append(ch)
    statements = [s for s in (stmt.strip() for stmt in statements) if s]
    executed = 0
    for stmt in statements:
        spark.sql(stmt)
        executed += 1
    print(f"  ✓ {label}: {executed} statement(s) ({rel_path})")

print(f"Creating tool functions in {TOOLS} + evaluation log in {GOLD}...")

# UC functions read the gold tables, so they can only be (re)created once the
# medallion pipeline has built them. On a fresh run (DROP_EXISTING=True) the
# gold layer doesn't exist yet — the job's agent_app_deploy task
# (2.Agent-App-Create-and-Deploy) creates the functions after etl_pipeline
# completes, before the app/prompt-testing/evaluation tasks that use them.
try:
    _gold_ready = spark.catalog.tableExists(f"{GOLD}.patient_overview")  # eager check (spark.table is lazy)
except Exception:
    _gold_ready = False

if _gold_ready:
    run_setup_sql("tools/gold_functions.sql", "UC tool functions (agent tools)")
else:
    print(f"  ⏭ {GOLD}.patient_overview not built yet — skipping UC function creation.")
    print("    (The job's agent_app_deploy task creates them after etl_pipeline")
    print("     builds the gold layer.)")
run_setup_sql("setup/agent_eval_log.sql", f"{AGENT_EVAL_LOG} table")
print("Tools layer ready — the app, prompt testing, and evaluation all use these functions.")

# COMMAND ----------

# DBTITLE 1,Create Volume
# ── Create UC Volume for raw FHIR data ─────────────────────
parts = VOLUME_PATH.strip("/").split("/")
if len(parts) >= 4 and parts[0] == "Volumes":
    vol_catalog = parts[1]
    vol_schema = parts[2]
    vol_name = parts[3]
    print(f"Creating volume: {vol_catalog}.{vol_schema}.{vol_name}...")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {vol_catalog}.{vol_schema}.{vol_name}")
    print(f"  ✓ Volume ready")
else:
    print(f"Warning: Could not parse volume path: {VOLUME_PATH}")

# COMMAND ----------

# DBTITLE 1,Create Pipeline Job
# MAGIC %md
# MAGIC ## Create the end-to-end pipeline Job (file arrival trigger)
# MAGIC
# MAGIC Creates the Databricks Job `pipeline.job_name` from `config.yaml` with 6 tasks:
# MAGIC **etl_pipeline** (Spark Declarative Pipeline — bronze ingestion, silver, gold) → `data_exploration` (1.Data-Exploration) + `agent_app_deploy` → `agent_prompt_testing` → `agent_evaluation` → `create_dashboard` (5.Create-Dashboard — renders/updates the Agent Intelligence Dashboard, then prints a direct, clickable link to it in its run output and exits with the dashboard URL as the task's exit value, so anyone on the Jobs page can open it in one click).
# MAGIC
# MAGIC The cell first **drops and recreates** the Spark Declarative Pipeline `pipeline.pipeline_name` from scratch — source SQL in `pipeline/{bronze,silver,gold}/`, bronze as its default schema — then references the new pipeline by ID (an existing pipeline is never reused, matching the drop-and-recreate of the job below).
# MAGIC
# MAGIC The job has a **file arrival trigger** on `VOLUME_PATH`: any new or modified file in the volume starts a run automatically — no notebook or button click needed.
# MAGIC `wait_after_last_change_seconds` batches a multi-file upload into a single run, and runs are queued (max 1 concurrent) so they never overlap.
# MAGIC
# MAGIC Any existing job with the same name is **dropped and recreated from scratch** (not reset), so a full notebook re-run always starts with a fresh job and trigger — matching `DROP_EXISTING=True` upstream. Note that deleting a job cancels its active runs.

# COMMAND ----------

# DBTITLE 1,Create Job with File Arrival Trigger
# ── Create / reset pipeline job with file arrival trigger ───
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import (
    NotebookTask, PipelineTask, TaskDependency, Task, QueueSettings,
    TriggerSettings, FileArrivalTriggerConfiguration, PauseStatus,
)

ws = WorkspaceClient()

TRIGGER_URL = VOLUME_PATH.rstrip("/") + "/"   # file arrival needs a trailing slash
MIN_SECONDS_BETWEEN_TRIGGERS = 60   # min gap between two triggered runs
WAIT_AFTER_LAST_CHANGE_SECONDS = 120  # wait for a multi-file upload to finish

# ── 1. Drop and recreate the Spark Declarative Pipeline (medallion ETL) ──
# Source SQL lives in <project>/pipeline/{bronze,silver,gold}/ — one dataset
# per file. Bronze is the pipeline's default schema; silver/gold are defined
# by static schema-qualified names inside the SQL itself. Raw FHIR files are
# read from VOLUME_PATH via the pipeline's volume_path parameter.
PIPELINE_NAME = cfg["pipeline_name"]  # top-level key in config.yaml, anchored on app_name
PIPELINE_ROOT = f"{BASE_PATH}/pipeline"

import time

PIPELINE_ID = next(
    (p.pipeline_id for p in ws.pipelines.list_pipelines() if p.name == PIPELINE_NAME), None
)
# Drop-and-recreate (NOT reuse): guarantees a fully fresh pipeline object,
# matching the drop-and-recreate of the job below, so a full notebook re-run
# always starts clean. WARNING: deleting a pipeline cancels its active update
# — run this cell when no pipeline/job run is in flight. Published tables are
# NOT dropped by this delete; run it as part of a full notebook re-run with
# DROP_EXISTING=True so the catalog is wiped first and the fresh pipeline
# builds from scratch (a new pipeline cannot adopt tables owned by the old one).
if PIPELINE_ID:
    print(f"Pipeline '{PIPELINE_NAME}' exists (ID: {PIPELINE_ID}) — dropping it...")
    ws.api_client.do("DELETE", f"/api/2.0/pipelines/{PIPELINE_ID}")
    for _ in range(30):  # wait until fully deleted before reusing the name
        if not any(p.pipeline_id == PIPELINE_ID for p in ws.pipelines.list_pipelines()):
            break
        time.sleep(10)
    else:
        raise TimeoutError(f"Pipeline '{PIPELINE_NAME}' still deleting after 300s — re-run this cell.")
    print("  Dropped. Recreating from scratch...")

spec = {
    "name": PIPELINE_NAME,
    "catalog": CATALOG,
    "schema": BRONZE_SCHEMA,          # bronze = pipeline default schema
    "channel": "CURRENT",
    "photon": True,
    "serverless": True,
    "libraries": [
        {"glob": {"include": f"{PIPELINE_ROOT}/{layer}/**"}}
        for layer in ("bronze", "silver", "gold")
    ],
    "parameters": [{"key": "volume_path", "value": VOLUME_PATH}],
}
PIPELINE_ID = ws.api_client.do("POST", "/api/2.0/pipelines", body=spec)["pipeline_id"]
print(f"Pipeline '{PIPELINE_NAME}' created (ID: {PIPELINE_ID}).")

# ── 2. Job tasks: pipeline first, then notebooks ──
# Pipeline notebooks live in <project>/notebooks/ (NOTEBOOKS_PATH from setup.init())
def nb(name):
    return NotebookTask(notebook_path=f"{NOTEBOOKS_PATH}/{name}")

tasks = [
    Task(task_key="etl_pipeline",
         pipeline_task=PipelineTask(pipeline_id=PIPELINE_ID)),
    Task(task_key="data_exploration",
         notebook_task=nb("1.Data-Exploration"),
         depends_on=[TaskDependency(task_key="etl_pipeline")]),
    Task(task_key="agent_app_deploy",
         notebook_task=nb("2.Agent-App-Create-and-Deploy"),
         depends_on=[TaskDependency(task_key="etl_pipeline")]),
    Task(task_key="agent_prompt_testing",
         notebook_task=nb("3.Agent-Prompt-Testing"),
         depends_on=[TaskDependency(task_key="agent_app_deploy")]),
    Task(task_key="agent_evaluation",
         notebook_task=nb("4.Agent-Evaluation"),
         depends_on=[TaskDependency(task_key="agent_prompt_testing")]),
    Task(task_key="create_dashboard",
         notebook_task=nb("5.Create-Dashboard"),
         depends_on=[TaskDependency(task_key="agent_evaluation")]),
]

job_kwargs = dict(
    name=JOB_NAME,
    tasks=tasks,
    max_concurrent_runs=1,
    queue=QueueSettings(enabled=True),
    trigger=TriggerSettings(
        pause_status=PauseStatus.UNPAUSED,
        file_arrival=FileArrivalTriggerConfiguration(
            url=TRIGGER_URL,
            min_time_between_triggers_seconds=MIN_SECONDS_BETWEEN_TRIGGERS,
            wait_after_last_change_seconds=WAIT_AFTER_LAST_CHANGE_SECONDS,
        ),
    ),
)

existing_job_id = next((j.job_id for j in ws.jobs.list(name=JOB_NAME)
                        if j.settings and j.settings.name == JOB_NAME), None)

# Drop-and-recreate (NOT reset): guarantees a fully fresh job + trigger, so
# re-running this notebook from scratch always starts clean — matching
# DROP_EXISTING=True upstream. WARNING: deleting a job cancels any of its
# active runs; run this cell when no pipeline run is in flight.
if existing_job_id:
    print(f"Job '{JOB_NAME}' exists (ID: {existing_job_id}). Dropping it...")
    ws.jobs.delete(job_id=existing_job_id)
    print("  Dropped. Recreating from scratch...")

print(f"Creating job '{JOB_NAME}'...")
PIPELINE_JOB_ID = ws.jobs.create(**job_kwargs).job_id

print(f"\nJob ID: {PIPELINE_JOB_ID}")
print(f"URL: {ws.config.host}#job/{PIPELINE_JOB_ID}")
print(f"File arrival trigger: {TRIGGER_URL} (UNPAUSED)")
print(f"Pipeline: {PIPELINE_NAME} (ID: {PIPELINE_ID})")
print(f"Task notebooks: {NOTEBOOKS_PATH}/")
print("\nTask graph:")
print("  etl_pipeline (SDP: bronze -> silver -> gold)")
print("  etl_pipeline -> data_exploration (1.Data-Exploration)")
print("  etl_pipeline -> agent_app_deploy -> agent_prompt_testing -> agent_evaluation")
print("  agent_evaluation -> create_dashboard (5.Create-Dashboard — renders/updates the Agent Intelligence Dashboard,)")
print("    then prints a direct, clickable link to it as the task run output & exit value)")



# COMMAND ----------

# DBTITLE 1,Seed Volume from Dataset
# ── Seed UC volume from bundled dataset ─────────────────────
# The MIMIC-IV demo FHIR files ship with the code in `dataset/fhir/`, so a
# fresh workspace needs no manual upload — this cell copies any missing
# ndjson.gz files from the workspace folder into the UC volume.
#
# Run this AFTER the job-creation cell above: the file arrival trigger is
# already live, so these files 'arriving' in the volume fire the first
# pipeline run automatically.
import os

if not DATASET_PATH or not os.path.exists(DATASET_PATH):
    raise FileNotFoundError(
        f"Dataset folder not found: {DATASET_PATH!r}. "
        "Expected the MIMIC-IV demo ndjson.gz files bundled at dataset/fhir/."
    )

src_files = sorted(
    f.name for f in dbutils.fs.ls(f"file:{DATASET_PATH}")
    if f.name.endswith(".ndjson.gz")
)
if not src_files:
    raise FileNotFoundError(f"No .ndjson.gz files found in {DATASET_PATH}")

try:
    dst_files = {f.name for f in dbutils.fs.ls(VOLUME_PATH)}
except Exception:
    dst_files = set()  # volume directory not created yet

missing = [f for f in src_files if f not in dst_files]

if missing:
    print(f"Seeding volume with {len(missing)}/{len(src_files)} file(s) from {DATASET_PATH}...")
    # Runs that existed BEFORE this seed — a new run (run_id not in this set)
    # is what proves the file arrival trigger actually fired.
    _prior_runs = {r.run_id for r in ws.jobs.list_runs(job_id=PIPELINE_JOB_ID)}
    for fname in missing:
        dbutils.fs.cp(f"file:{DATASET_PATH}/{fname}", f"{VOLUME_PATH.rstrip('/')}/{fname}")
        print(f"  ✓ {fname}")
    print(f"\n→ {len(missing)} new file(s) arrived — waiting for the file arrival trigger to fire the first run")

    # The trigger batches arrivals for WAIT_AFTER_LAST_CHANGE_SECONDS before
    # starting a run, so wait past that window, then confirm a run really
    # started. Occasionally the seed lands before a just-created trigger is
    # fully initialized and no run ever fires (race); then start the run
    # manually, so a full setup re-run ALWAYS ends with the pipeline running.
    import time
    _batch_s = globals().get("WAIT_AFTER_LAST_CHANGE_SECONDS", 120)
    time.sleep(_batch_s + 10)
    _new_run = None
    for _ in range(8):  # up to ~2 more minutes
        _new_run = next(
            (r for r in ws.jobs.list_runs(job_id=PIPELINE_JOB_ID)
             if r.run_id not in _prior_runs), None)
        if _new_run:
            break
        time.sleep(15)
    if _new_run:
        print(f"  ✓ File arrival trigger fired run {_new_run.run_id} automatically.")
    else:
        _started = ws.jobs.run_now(job_id=PIPELINE_JOB_ID)
        print(f"  ⚠ Trigger did not fire (initialization race) — started run {_started.run_id} manually.")
else:
    print(f"Volume already up to date — all {len(src_files)} dataset files present.")
    print("(No new files, so no run is triggered; the pipeline already processed them.)")

print(f"\nVolume: {VOLUME_PATH} ({len(src_files)} dataset files available)")

# COMMAND ----------

# DBTITLE 1,Verify Setup
# ── Verify setup ───────────────────────────────────────────
print("=" * 60)
print("ENVIRONMENT SETUP COMPLETE")
print("=" * 60)

# Verify catalog
catalogs = spark.sql("SHOW CATALOGS").filter(f"catalog == '{CATALOG}'").collect()
print(f"  Catalog: {CATALOG} {'✓' if catalogs else '✗'}")

# Verify schemas
for layer, schema_name in cfg["schemas"].items():
    fqsn = f"{CATALOG}.{schema_name}"
    exists = spark.sql(f"SHOW SCHEMAS IN {CATALOG}").filter(f"databaseName == '{schema_name}'").collect()
    print(f"  Schema {layer}: {fqsn} {'✓' if exists else '✗'}")

# Verify volume
parts = VOLUME_PATH.strip("/").split("/")
if len(parts) >= 4 and parts[0] == "Volumes":
    vol_fqn = f"{parts[1]}.{parts[2]}.{parts[3]}"
    try:
        vols = spark.sql(f"SHOW VOLUMES IN {parts[1]}.{parts[2]}").filter(f"volume_name == '{parts[3]}'").collect()
        print(f"  Volume: {vol_fqn} {'✓' if vols else '✗'}")
    except Exception:
        print(f"  Volume: {vol_fqn} (check manually)")

# Verify dataset files in volume
try:
    n_files = len([f for f in dbutils.fs.ls(VOLUME_PATH) if f.name.endswith(".ndjson.gz")])
except Exception:
    n_files = 0
print(f"  Dataset files in volume: {n_files} {'✓' if n_files > 0 else '✗ (run the seed cell above)'}")

# Verify job + file arrival trigger
try:
    _job = ws.jobs.get(PIPELINE_JOB_ID)
    _fa = _job.settings.trigger.file_arrival if _job.settings.trigger else None
    print(f"  Job: {JOB_NAME} (ID {PIPELINE_JOB_ID}) ✓")
    print(f"  File arrival trigger: {_fa.url if _fa else 'MISSING ✗'} "
          f"[{_job.settings.trigger.pause_status.value if _fa else '-'}]")
    # Every task's pipeline or notebook must exist
    for _t in _job.settings.tasks:
        if _t.pipeline_task:
            try:
                ws.pipelines.get(_t.pipeline_task.pipeline_id)
                print(f"    task {_t.task_key}: pipeline {_t.pipeline_task.pipeline_id} ✓")
            except Exception:
                print(f"    task {_t.task_key}: pipeline {_t.pipeline_task.pipeline_id} ✗ (not found)")
        else:
            _p = _t.notebook_task.notebook_path
            try:
                ws.workspace.get_status(_p)
                print(f"    task {_t.task_key}: {_p} ✓")
            except Exception:
                print(f"    task {_t.task_key}: {_p} ✗ (not found)")
except Exception as e:
    print(f"  Job: ✗ ({e})")

# Verify the Spark Declarative Pipeline
try:
    _pl = ws.pipelines.get(PIPELINE_ID)
    print(f"  Pipeline: {_pl.spec.name} (ID {PIPELINE_ID}) ✓")
except Exception as e:
    print(f"  Pipeline: ✗ ({e})")

# Verify the UC tool functions (agent app's tools, tools schema) + evaluation log table
try:
    spark.sql(f"USE CATALOG {CATALOG}")  # SHOW USER FUNCTIONS requires the catalog to be current
    _fns = [r["function"] for r in spark.sql(f"SHOW USER FUNCTIONS IN {TOOLS_SCHEMA}").collect()]
    print(f"  UC functions in {TOOLS}: {len(_fns)} " + ("✓" if len(_fns) >= 7 else "✗ (created by the job's agent_app_deploy task after the pipeline builds gold — re-run this cell once the job finishes)"))
except Exception as e:
    print(f"  UC functions in {TOOLS}: ✗ ({e})")
try:
    spark.table(f"{GOLD}.{AGENT_EVAL_LOG}")
    print(f"  Eval log table: {GOLD}.{AGENT_EVAL_LOG} ✓")
except Exception:
    print(f"  Eval log table: {GOLD}.{AGENT_EVAL_LOG} ✗ (run the gold functions cell)")

print("\nPipeline runs automatically when new files arrive in the volume — monitor it in the Jobs UI.")