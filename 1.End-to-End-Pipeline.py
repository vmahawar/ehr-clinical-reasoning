# Databricks notebook source
# DBTITLE 1,End-to-End Pipeline
# MAGIC %md
# MAGIC # ClinFit-Agent End-to-End Pipeline
# MAGIC
# MAGIC Orchestrates the full thesis pipeline: Bronze (Ingestion) → EDA → Silver → Gold → **Agent App Create & Deploy** → **Prompt Testing** → **Agent Evaluation** — either as a scheduled Databricks Job or as child notebooks run from this notebook.
# MAGIC
# MAGIC Requires `0.Environment-Setup` to have been run at least once in this workspace (catalog, schemas, UC volume, and seeded dataset).

# COMMAND ----------

# DBTITLE 1,Create Databricks Job
# MAGIC %md
# MAGIC ## 1. Create Databricks Job (run once per workspace)
# MAGIC
# MAGIC This cell creates a monitorable Databricks Job with 6 tasks and dependencies
# MAGIC (medallion layers + agent app deploy + prompt testing).
# MAGIC Run this cell once to create the job, then use the Jobs UI to trigger runs and monitor progress.
# MAGIC The job uses the same config.yaml values as the pipeline runner below.

# COMMAND ----------

# DBTITLE 1,Create Job via SDK
# MAGIC %pip install -r setup/requirements.txt -q
# MAGIC import sys, importlib
# MAGIC sys.path.insert(0, "setup")
# MAGIC if 'setup' in sys.modules:
# MAGIC     importlib.reload(sys.modules['setup'])
# MAGIC from setup import init
# MAGIC init()  # Injects BASE_PATH, JOB_NAME, BRONZE_SCHEMA, etc. into global scope
# MAGIC
# MAGIC from databricks.sdk import WorkspaceClient
# MAGIC from databricks.sdk.service.jobs import JobTaskSettings, NotebookTask, TaskDependency
# MAGIC
# MAGIC ws = WorkspaceClient()
# MAGIC
# MAGIC # Variables injected by init() above
# MAGIC
# MAGIC # Check if job already exists
# MAGIC existing_jobs = ws.jobs.list(name=JOB_NAME)
# MAGIC existing_job_id = None
# MAGIC for j in existing_jobs:
# MAGIC     if j.settings and j.settings.name == JOB_NAME:
# MAGIC         existing_job_id = j.job_id
# MAGIC         break
# MAGIC
# MAGIC if existing_job_id:
# MAGIC     print(f"Job '{JOB_NAME}' already exists (ID: {existing_job_id}). Resetting with latest config...")
# MAGIC     ws.jobs.reset(job_id=existing_job_id, new_settings={
# MAGIC         "name": JOB_NAME,
# MAGIC         "tasks": [
# MAGIC             JobTaskSettings(
# MAGIC                 task_key="bronze_ingestion",
# MAGIC                 notebook_task=NotebookTask(
# MAGIC                     notebook_path=f"{BASE_PATH}/2.Data-Ingestion-Raw-to-Bronze",
# MAGIC                     base_parameters={
# MAGIC                         "volume_path": VOLUME_PATH,
# MAGIC                         "target_schema": BRONZE_SCHEMA,
# MAGIC                     },
# MAGIC                 ),
# MAGIC             ),
# MAGIC             JobTaskSettings(
# MAGIC                 task_key="bronze_eda",
# MAGIC                 notebook_task=NotebookTask(
# MAGIC                     notebook_path=f"{BASE_PATH}/3.Bronze-EDA-Data-Exploration",
# MAGIC                     base_parameters={
# MAGIC                         "target_schema": BRONZE_SCHEMA,
# MAGIC                     },
# MAGIC                 ),
# MAGIC                 depends_on=[TaskDependency(task_key="bronze_ingestion")],
# MAGIC             ),
# MAGIC             JobTaskSettings(
# MAGIC                 task_key="silver_transform",
# MAGIC                 notebook_task=NotebookTask(
# MAGIC                     notebook_path=f"{BASE_PATH}/4.Bronze-to-Silver-Transformation",
# MAGIC                     base_parameters={
# MAGIC                         "bronze_schema": BRONZE_SCHEMA,
# MAGIC                         "silver_schema": SILVER_SCHEMA,
# MAGIC                     },
# MAGIC                 ),
# MAGIC                 depends_on=[TaskDependency(task_key="bronze_ingestion")],
# MAGIC             ),
# MAGIC             JobTaskSettings(
# MAGIC                 task_key="gold_aggregation",
# MAGIC                 notebook_task=NotebookTask(
# MAGIC                     notebook_path=f"{BASE_PATH}/5.Silver-to-Gold-Aggregation",
# MAGIC                     base_parameters={
# MAGIC                         "silver_schema": SILVER_SCHEMA,
# MAGIC                         "gold_schema": GOLD_SCHEMA,
# MAGIC                     },
# MAGIC                 ),
# MAGIC                 depends_on=[TaskDependency(task_key="silver_transform")],
# MAGIC             ),
# MAGIC             JobTaskSettings(
# MAGIC                 task_key="agent_app_deploy",
# MAGIC                 notebook_task=NotebookTask(
# MAGIC                     notebook_path=f"{BASE_PATH}/6.Agent-App-Create-Deploy",
# MAGIC                 ),
# MAGIC                 depends_on=[TaskDependency(task_key="gold_aggregation")],
# MAGIC             ),
# MAGIC             JobTaskSettings(
# MAGIC                 task_key="agent_prompt_testing",
# MAGIC                 notebook_task=NotebookTask(
# MAGIC                     notebook_path=f"{BASE_PATH}/7.Agent-Prompt-Testing",
# MAGIC                 ),
# MAGIC                 depends_on=[TaskDependency(task_key="agent_app_deploy")],
# MAGIC             ),
# MAGIC             JobTaskSettings(
# MAGIC                 task_key="agent_evaluation",
# MAGIC                 notebook_task=NotebookTask(
# MAGIC                     notebook_path=f"{BASE_PATH}/8.Agent-Evaluation",
# MAGIC                 ),
# MAGIC                 depends_on=[TaskDependency(task_key="agent_prompt_testing")],
# MAGIC             ),
# MAGIC         ],
# MAGIC     })
# MAGIC     job_id = existing_job_id
# MAGIC else:
# MAGIC     print(f"Creating job '{JOB_NAME}'...")
# MAGIC     job = ws.jobs.create(
# MAGIC         name=JOB_NAME,
# MAGIC         tasks=[
# MAGIC             JobTaskSettings(
# MAGIC                 task_key="bronze_ingestion",
# MAGIC                 notebook_task=NotebookTask(
# MAGIC                     notebook_path=f"{BASE_PATH}/2.Data-Ingestion-Raw-to-Bronze",
# MAGIC                     base_parameters={
# MAGIC                         "volume_path": VOLUME_PATH,
# MAGIC                         "target_schema": BRONZE_SCHEMA,
# MAGIC                     },
# MAGIC                 ),
# MAGIC             ),
# MAGIC             JobTaskSettings(
# MAGIC                 task_key="bronze_eda",
# MAGIC                 notebook_task=NotebookTask(
# MAGIC                     notebook_path=f"{BASE_PATH}/3.Bronze-EDA-Data-Exploration",
# MAGIC                     base_parameters={
# MAGIC                         "target_schema": BRONZE_SCHEMA,
# MAGIC                     },
# MAGIC                 ),
# MAGIC                 depends_on=[TaskDependency(task_key="bronze_ingestion")],
# MAGIC             ),
# MAGIC             JobTaskSettings(
# MAGIC                 task_key="silver_transform",
# MAGIC                 notebook_task=NotebookTask(
# MAGIC                     notebook_path=f"{BASE_PATH}/4.Bronze-to-Silver-Transformation",
# MAGIC                     base_parameters={
# MAGIC                         "bronze_schema": BRONZE_SCHEMA,
# MAGIC                         "silver_schema": SILVER_SCHEMA,
# MAGIC                     },
# MAGIC                 ),
# MAGIC                 depends_on=[TaskDependency(task_key="bronze_ingestion")],
# MAGIC             ),
# MAGIC             JobTaskSettings(
# MAGIC                 task_key="gold_aggregation",
# MAGIC                 notebook_task=NotebookTask(
# MAGIC                     notebook_path=f"{BASE_PATH}/5.Silver-to-Gold-Aggregation",
# MAGIC                     base_parameters={
# MAGIC                         "silver_schema": SILVER_SCHEMA,
# MAGIC                         "gold_schema": GOLD_SCHEMA,
# MAGIC                     },
# MAGIC                 ),
# MAGIC                 depends_on=[TaskDependency(task_key="silver_transform")],
# MAGIC             ),
# MAGIC             JobTaskSettings(
# MAGIC                 task_key="agent_app_deploy",
# MAGIC                 notebook_task=NotebookTask(
# MAGIC                     notebook_path=f"{BASE_PATH}/6.Agent-App-Create-Deploy",
# MAGIC                 ),
# MAGIC                 depends_on=[TaskDependency(task_key="gold_aggregation")],
# MAGIC             ),
# MAGIC             JobTaskSettings(
# MAGIC                 task_key="agent_prompt_testing",
# MAGIC                 notebook_task=NotebookTask(
# MAGIC                     notebook_path=f"{BASE_PATH}/7.Agent-Prompt-Testing",
# MAGIC                 ),
# MAGIC                 depends_on=[TaskDependency(task_key="agent_app_deploy")],
# MAGIC             ),
# MAGIC             JobTaskSettings(
# MAGIC                 task_key="agent_evaluation",
# MAGIC                 notebook_task=NotebookTask(
# MAGIC                     notebook_path=f"{BASE_PATH}/8.Agent-Evaluation",
# MAGIC                 ),
# MAGIC                 depends_on=[TaskDependency(task_key="agent_prompt_testing")],
# MAGIC             ),
# MAGIC         ],
# MAGIC     )
# MAGIC     job_id = job.job_id
# MAGIC
# MAGIC print(f"\nJob created/reset: {JOB_NAME}")
# MAGIC print(f"Job ID: {job_id}")
# MAGIC print(f"URL: {ws.config.host}#jobs/{job_id}")
# MAGIC print(f"\nTask dependency graph:")
# MAGIC print(f"  bronze_ingestion -> bronze_eda")
# MAGIC print(f"  bronze_ingestion -> silver_transform -> gold_aggregation")
# MAGIC print(f"  gold_aggregation -> agent_app_deploy -> agent_prompt_testing -> agent_evaluation")

# COMMAND ----------

# DBTITLE 1,Run Pipeline
# MAGIC %md
# MAGIC ## 2. Run Pipeline
# MAGIC
# MAGIC Executes Bronze (Ingestion) → EDA → Silver → Gold → Agent App Deploy → Prompt Testing → Agent Evaluation as child notebooks with timing, error handling, and status reporting.

# COMMAND ----------

# DBTITLE 1,Pipeline Configuration
import time
import sys, importlib

sys.path.insert(0, "setup")
if 'setup' in sys.modules:
    importlib.reload(sys.modules['setup'])
from setup import init
init()  # Injects VOLUME_PATH, BRONZE_SCHEMA, etc. into global scope

# Pipeline steps
steps = [
    {
        "name": "2. Bronze Ingestion",
        "path": f"{BASE_PATH}/2.Data-Ingestion-Raw-to-Bronze",
        "skip": False,
        "notebook_params": {
            "volume_path": VOLUME_PATH,
            "target_schema": BRONZE_SCHEMA,
        },
    },
    {
        "name": "3. Bronze EDA",
        "path": f"{BASE_PATH}/3.Bronze-EDA-Data-Exploration",
        "skip": SKIP_EDA,
        "notebook_params": {
            "target_schema": BRONZE_SCHEMA,
        },
    },
    {
        "name": "4. Bronze to Silver",
        "path": f"{BASE_PATH}/4.Bronze-to-Silver-Transformation",
        "skip": False,
        "notebook_params": {
            "bronze_schema": BRONZE_SCHEMA,
            "silver_schema": SILVER_SCHEMA,
        },
    },
    {
        "name": "5. Silver to Gold",
        "path": f"{BASE_PATH}/5.Silver-to-Gold-Aggregation",
        "skip": False,
        "notebook_params": {
            "silver_schema": SILVER_SCHEMA,
            "gold_schema": GOLD_SCHEMA,
        },
    },
    {
        "name": "6. Agent App Create & Deploy",
        "path": f"{BASE_PATH}/6.Agent-App-Create-Deploy",
        "skip": False,
        "notebook_params": {},
    },
    {
        "name": "7. Agent Prompt Testing",
        "path": f"{BASE_PATH}/7.Agent-Prompt-Testing",
        "skip": False,
        "notebook_params": {},
    },
    {
        "name": "8. Agent Evaluation",
        "path": f"{BASE_PATH}/8.Agent-Evaluation",
        "skip": False,
        "notebook_params": {},
    },
]

print(f"Pipeline base path: {BASE_PATH}")
print(f"Volume path: {VOLUME_PATH}")
print(f"Schemas: bronze={BRONZE_SCHEMA}, silver={SILVER_SCHEMA}, gold={GOLD_SCHEMA}")
print(f"Steps: {len(steps)} ({sum(1 for s in steps if not s['skip'])} active, {sum(1 for s in steps if s['skip'])} skipped)\n")

# COMMAND ----------

# DBTITLE 1,Run Pipeline Steps
# ── Run Pipeline ───────────────────────────────────────────────────
results = []

for i, step in enumerate(steps, 1):
    name = step["name"]
    path = step["path"]
    skip = step["skip"]
    params = step["notebook_params"]

    if skip:
        print(f"\n[{i}/{len(steps)}] SKIPPED: {name}")
        results.append((name, "SKIPPED", 0, ""))
        continue

    print(f"\n[{i}/{len(steps)}] RUNNING: {name}")
    print(f"  Path: {path}")
    if params:
        print(f"  Params: {params}")

    start = time.time()
    try:
        dbutils.notebook.run(path, timeout_seconds=TIMEOUT, arguments=params)
        elapsed = time.time() - start
        print(f"  COMPLETED in {elapsed:.1f}s")
        results.append((name, "SUCCESS", elapsed, ""))
    except Exception as e:
        elapsed = time.time() - start
        error_msg = str(e)[:200]
        print(f"  FAILED after {elapsed:.1f}s: {error_msg}")
        results.append((name, "FAILED", elapsed, error_msg))
        print(f"\n*** Pipeline halted at step {i}: {name} ***")
        break

print("\n" + "="*60)
print("PIPELINE SUMMARY")
print("="*60)
for name, status, elapsed, error in results:
    marker = "V" if status == "SUCCESS" else ("-" if status == "SKIPPED" else "X")
    print(f"  [{marker}] {name:25s} {status:8s} {elapsed:6.1f}s  {error}")

failed = [r for r in results if r[1] == "FAILED"]
if failed:
    print(f"\n*** {len(failed)} step(s) FAILED ***")
else:
    print("\n*** All steps completed successfully ***")