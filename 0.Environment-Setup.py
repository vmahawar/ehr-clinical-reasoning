# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Environment Setup
# MAGIC %md
# MAGIC # Environment Setup
# MAGIC
# MAGIC Run once per workspace: creates the Unity Catalog catalog, schemas, and UC volume from `config.yaml`, creates the end-to-end pipeline **Databricks Job** with a **file arrival trigger** on the volume, and then seeds the volume with the MIMIC-IV demo FHIR files bundled in `dataset/fhir/`.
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
print(f"Schemas: raw, bronze, silver, gold")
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
# MAGIC Creates the Databricks Job `pipeline.job_name` from `config.yaml` with 7 tasks:
# MAGIC Bronze ingestion → EDA / Silver → Gold → Agent App deploy → Prompt testing → Evaluation.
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
    NotebookTask, TaskDependency, Task, QueueSettings,
    TriggerSettings, FileArrivalTriggerConfiguration, PauseStatus,
)

ws = WorkspaceClient()

TRIGGER_URL = VOLUME_PATH.rstrip("/") + "/"   # file arrival needs a trailing slash
MIN_SECONDS_BETWEEN_TRIGGERS = 60   # min gap between two triggered runs
WAIT_AFTER_LAST_CHANGE_SECONDS = 120  # wait for a multi-file upload to finish

# Pipeline notebooks live in <project>/notebooks/ (NOTEBOOKS_PATH from setup.init())
def nb(name, params=None):
    return NotebookTask(notebook_path=f"{NOTEBOOKS_PATH}/{name}", base_parameters=params or {})

tasks = [
    Task(task_key="bronze_ingestion",
         notebook_task=nb("2.Data-Ingestion-Raw-to-Bronze",
                          {"volume_path": VOLUME_PATH, "target_schema": BRONZE_SCHEMA})),
    Task(task_key="bronze_eda",
         notebook_task=nb("3.Bronze-EDA-Data-Exploration", {"target_schema": BRONZE_SCHEMA}),
         depends_on=[TaskDependency(task_key="bronze_ingestion")]),
    Task(task_key="silver_transform",
         notebook_task=nb("4.Bronze-to-Silver-Transformation",
                          {"bronze_schema": BRONZE_SCHEMA, "silver_schema": SILVER_SCHEMA}),
         depends_on=[TaskDependency(task_key="bronze_ingestion")]),
    Task(task_key="gold_aggregation",
         notebook_task=nb("5.Silver-to-Gold-Aggregation",
                          {"silver_schema": SILVER_SCHEMA, "gold_schema": GOLD_SCHEMA}),
         depends_on=[TaskDependency(task_key="silver_transform")]),
    Task(task_key="agent_app_deploy",
         notebook_task=nb("6.Agent-App-Create-and-Deploy"),
         depends_on=[TaskDependency(task_key="gold_aggregation")]),
    Task(task_key="agent_prompt_testing",
         notebook_task=nb("7.Agent-Prompt-Testing"),
         depends_on=[TaskDependency(task_key="agent_app_deploy")]),
    Task(task_key="agent_evaluation",
         notebook_task=nb("8.Agent-Evaluation"),
         depends_on=[TaskDependency(task_key="agent_prompt_testing")]),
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
print(f"Task notebooks: {NOTEBOOKS_PATH}/")
print("\nTask graph:")
print("  bronze_ingestion -> bronze_eda")
print("  bronze_ingestion -> silver_transform -> gold_aggregation")
print("  gold_aggregation -> agent_app_deploy -> agent_prompt_testing -> agent_evaluation")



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
    for fname in missing:
        dbutils.fs.cp(f"file:{DATASET_PATH}/{fname}", f"{VOLUME_PATH.rstrip('/')}/{fname}")
        print(f"  ✓ {fname}")
    print(f"\n→ {len(missing)} new file(s) arrived — the file arrival trigger will fire the first pipeline run.")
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
    # Every task notebook must exist at its configured path
    for _t in _job.settings.tasks:
        _p = _t.notebook_task.notebook_path
        try:
            ws.workspace.get_status(_p)
            print(f"    task {_t.task_key}: {_p} ✓")
        except Exception:
            print(f"    task {_t.task_key}: {_p} ✗ (not found)")
except Exception as e:
    print(f"  Job: ✗ ({e})")

print("\nPipeline runs automatically when new files arrive in the volume — monitor it in the Jobs UI.")