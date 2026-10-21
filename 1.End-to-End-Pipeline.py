# Databricks notebook source
# DBTITLE 1,End-to-End Pipeline
# MAGIC %md
# MAGIC # ClinFit-Agent End-to-End Pipeline
# MAGIC
# MAGIC Orchestrates the full thesis pipeline: Bronze (Ingestion) → EDA → Silver → Gold → **Agent App Create & Deploy** → **Prompt Testing** → **Agent Evaluation** as a Databricks Job. Step 1 creates (or updates) the job; Step 2 triggers a run and monitors it. All runs are tracked in the Jobs UI.
# MAGIC
# MAGIC Requires `0.Environment-Setup` to have been run at least once in this workspace (catalog, schemas, UC volume, and seeded dataset).

# COMMAND ----------

# DBTITLE 1,Create Databricks Job
# MAGIC %md
# MAGIC ## 1. Create Databricks Job
# MAGIC
# MAGIC Creates the Databricks Job with 7 tasks and dependencies (medallion layers + agent app deploy + prompt testing + evaluation).
# MAGIC If the job already exists, its settings are reset to the latest definition, so re-run this cell after changing any task.
# MAGIC Values (schemas, volume path, job name) come from config.yaml via `setup.init()`.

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
# MAGIC from databricks.sdk.service.jobs import NotebookTask, TaskDependency, Task, JobSettings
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
# MAGIC     ws.jobs.reset(job_id=existing_job_id, new_settings=JobSettings(
# MAGIC         name=JOB_NAME,
# MAGIC         tasks=[
# MAGIC             Task(
# MAGIC                 task_key="bronze_ingestion",
# MAGIC                 notebook_task=NotebookTask(
# MAGIC                     notebook_path=f"{BASE_PATH}/2.Data-Ingestion-Raw-to-Bronze",
# MAGIC                     base_parameters={
# MAGIC                         "volume_path": VOLUME_PATH,
# MAGIC                         "target_schema": BRONZE_SCHEMA,
# MAGIC                     },
# MAGIC                 ),
# MAGIC             ),
# MAGIC             Task(
# MAGIC                 task_key="bronze_eda",
# MAGIC                 notebook_task=NotebookTask(
# MAGIC                     notebook_path=f"{BASE_PATH}/3.Bronze-EDA-Data-Exploration",
# MAGIC                     base_parameters={
# MAGIC                         "target_schema": BRONZE_SCHEMA,
# MAGIC                     },
# MAGIC                 ),
# MAGIC                 depends_on=[TaskDependency(task_key="bronze_ingestion")],
# MAGIC             ),
# MAGIC             Task(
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
# MAGIC             Task(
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
# MAGIC             Task(
# MAGIC                 task_key="agent_app_deploy",
# MAGIC                 notebook_task=NotebookTask(
# MAGIC                     notebook_path=f"{BASE_PATH}/6.Agent-App-Create-and-Deploy",
# MAGIC                 ),
# MAGIC                 depends_on=[TaskDependency(task_key="gold_aggregation")],
# MAGIC             ),
# MAGIC             Task(
# MAGIC                 task_key="agent_prompt_testing",
# MAGIC                 notebook_task=NotebookTask(
# MAGIC                     notebook_path=f"{BASE_PATH}/7.Agent-Prompt-Testing",
# MAGIC                 ),
# MAGIC                 depends_on=[TaskDependency(task_key="agent_app_deploy")],
# MAGIC             ),
# MAGIC             Task(
# MAGIC                 task_key="agent_evaluation",
# MAGIC                 notebook_task=NotebookTask(
# MAGIC                     notebook_path=f"{BASE_PATH}/8.Agent-Evaluation",
# MAGIC                 ),
# MAGIC                 depends_on=[TaskDependency(task_key="agent_prompt_testing")],
# MAGIC             ),
# MAGIC         ],
# MAGIC     ))
# MAGIC     job_id = existing_job_id
# MAGIC else:
# MAGIC     print(f"Creating job '{JOB_NAME}'...")
# MAGIC     job = ws.jobs.create(
# MAGIC         name=JOB_NAME,
# MAGIC         tasks=[
# MAGIC             Task(
# MAGIC                 task_key="bronze_ingestion",
# MAGIC                 notebook_task=NotebookTask(
# MAGIC                     notebook_path=f"{BASE_PATH}/2.Data-Ingestion-Raw-to-Bronze",
# MAGIC                     base_parameters={
# MAGIC                         "volume_path": VOLUME_PATH,
# MAGIC                         "target_schema": BRONZE_SCHEMA,
# MAGIC                     },
# MAGIC                 ),
# MAGIC             ),
# MAGIC             Task(
# MAGIC                 task_key="bronze_eda",
# MAGIC                 notebook_task=NotebookTask(
# MAGIC                     notebook_path=f"{BASE_PATH}/3.Bronze-EDA-Data-Exploration",
# MAGIC                     base_parameters={
# MAGIC                         "target_schema": BRONZE_SCHEMA,
# MAGIC                     },
# MAGIC                 ),
# MAGIC                 depends_on=[TaskDependency(task_key="bronze_ingestion")],
# MAGIC             ),
# MAGIC             Task(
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
# MAGIC             Task(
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
# MAGIC             Task(
# MAGIC                 task_key="agent_app_deploy",
# MAGIC                 notebook_task=NotebookTask(
# MAGIC                     notebook_path=f"{BASE_PATH}/6.Agent-App-Create-and-Deploy",
# MAGIC                 ),
# MAGIC                 depends_on=[TaskDependency(task_key="gold_aggregation")],
# MAGIC             ),
# MAGIC             Task(
# MAGIC                 task_key="agent_prompt_testing",
# MAGIC                 notebook_task=NotebookTask(
# MAGIC                     notebook_path=f"{BASE_PATH}/7.Agent-Prompt-Testing",
# MAGIC                 ),
# MAGIC                 depends_on=[TaskDependency(task_key="agent_app_deploy")],
# MAGIC             ),
# MAGIC             Task(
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

# DBTITLE 1,Run Databricks Job
# MAGIC %md
# MAGIC ## 2. Run Databricks Job
# MAGIC
# MAGIC Triggers a run of the job created in Step 1 (visible in the Jobs UI with run history, task graph, and status), then polls task status until the run finishes. If a run is already active, it monitors that run instead of starting a new one. Set `WAIT_FOR_COMPLETION = False` to trigger and return immediately.

# COMMAND ----------

# DBTITLE 1,Trigger and Monitor Job Run
import time
from databricks.sdk.service.jobs import RunLifeCycleState

# ws and JOB_NAME come from Step 1
WAIT_FOR_COMPLETION = True   # Set False to just trigger and return
POLL_SECONDS = 30

# Resolve the job by name
job_id = next((j.job_id for j in ws.jobs.list(name=JOB_NAME)
               if j.settings and j.settings.name == JOB_NAME), None)
if job_id is None:
    raise ValueError(f"Job '{JOB_NAME}' not found. Run the 'Create Job via SDK' cell first.")

# Avoid overlapping runs of the same pipeline
active = list(ws.jobs.list_runs(job_id=job_id, active_only=True))
if active:
    run_id = active[0].run_id
    print(f"A run is already active (run_id={run_id}); monitoring it instead of starting a new one.")
else:
    run_id = ws.jobs.run_now(job_id=job_id).run_id
    print(f"Triggered job '{JOB_NAME}' (job_id={job_id}), run_id={run_id}")

run = ws.jobs.get_run(run_id)
print(f"Run URL: {run.run_page_url}\n")

terminal = {RunLifeCycleState.TERMINATED, RunLifeCycleState.SKIPPED, RunLifeCycleState.INTERNAL_ERROR}
last = None
while WAIT_FOR_COMPLETION:
    run = ws.jobs.get_run(run_id)
    snapshot = {t.task_key: (t.state.result_state or t.state.life_cycle_state).value
                for t in (run.tasks or [])}
    if snapshot != last:
        print(time.strftime("%H:%M:%S"), " | ".join(f"{k}: {v}" for k, v in snapshot.items()))
        last = snapshot
    if run.state.life_cycle_state in terminal:
        break
    time.sleep(POLL_SECONDS)

run = ws.jobs.get_run(run_id)
print(f"\nRun state: {run.state.life_cycle_state.value} / "
      f"{run.state.result_state.value if run.state.result_state else 'IN_PROGRESS'}")
if run.state.state_message:
    print(f"Message: {run.state.state_message}")