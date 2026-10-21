# Databricks notebook source
# DBTITLE 1,ClinFit Agent App Create and Deploy
# MAGIC %md
# MAGIC # ClinFit-Agent App — Create & Deploy
# MAGIC
# MAGIC Programmatically creates and deploys the **ClinFit-Agent** Databricks App from the bundled DAB project (`clinfit-agent/`) using the **Databricks Python SDK**.
# MAGIC
# MAGIC > The Databricks CLI is not supported from notebook shells on serverless compute, so this notebook uses the SDK (`w.apps.*`) instead of `databricks bundle deploy`.
# MAGIC
# MAGIC * Snapshot mode: app source is read live from `/Workspace/.../clinfit-agent/` (includes `app.yaml` + DAB `databricks.yml`)
# MAGIC * Compute: MEDIUM
# MAGIC * Resources (11): AI Gateway model service (EXECUTE), MLflow experiment (CAN_EDIT), 7 gold UC functions (EXECUTE), gold `patient_overview` table (SELECT), SQL warehouse (CAN_USE)
# MAGIC
# MAGIC **Idempotent:** re-running is safe — reuses the app if it already exists.
# MAGIC **Prerequisites:** `0.Environment-Setup` run, gold tables + UC functions created (pipeline 1), and `clinfit-agent/` source folder present.
# MAGIC **To pick up source code changes:** set `REDEPLOY = True` in the redeploy cell (stop → start re-reads the snapshot).

# COMMAND ----------

# DBTITLE 1,Load Config
# MAGIC %md
# MAGIC ## 1. Load Config
# MAGIC
# MAGIC All app settings come from `config.yaml` (`app_name`, `serving_endpoint`, `experiment_name`, catalog/schemas, `warehouse_id`) — so deploying to a new workspace (e.g. Academy) only requires editing the config.

# COMMAND ----------

# DBTITLE 1,Load Config
# ── Load config ───────────────────────────────────────────
%pip install -r setup/requirements.txt -q
import sys, importlib
sys.path.insert(0, "setup")
if 'setup' in sys.modules:
    importlib.reload(sys.modules['setup'])
from setup import init
init()  # Injects CATALOG, GOLD, BASE_PATH, WAREHOUSE_ID, etc.

# ── App configuration (from config.yaml) ──────────────────
APP_NAME = cfg.get("app_name", "clinfit-agent")
APP_DESCRIPTION = "ClinFit-Agent — multi-agent clinical reasoning and fitness assessment from MIMIC-IV EHRs"
APP_SOURCE = f"{BASE_PATH}/clinfit-agent"      # DAB project folder (app.yaml + databricks.yml + source)

print(f"App name:        {APP_NAME}")
print(f"App source:      {APP_SOURCE}")
SERVING_ENDPOINT = f"{CATALOG}.{cfg['model_service_schema']}.{cfg['model_service_name']}"
print(f"Serving endpoint:{SERVING_ENDPOINT}")
print(f"Experiment:      {cfg['experiment_name']}")
print(f"Gold schema:     {GOLD}")
print(f"Warehouse ID:    {WAREHOUSE_ID}")

# COMMAND ----------

# DBTITLE 1,Ensure Model Service
# MAGIC %md
# MAGIC ## 1b. Ensure AI Gateway Model Service
# MAGIC
# MAGIC `system.ai.*` model services are Databricks-owned — a **new** app can no longer be granted EXECUTE on them (it requires MANAGE, which users cannot obtain). We therefore create (idempotently) our own model service `healthcare.agent_services.clinfit_agent_llm` that routes to `system.ai.llama-4-maverick`. We own it → full MANAGE → attachable to the app as a resource. `app.yaml` injects its name into `SERVING_ENDPOINT_NAME` via the `serving-endpoint` resource.

# COMMAND ----------

# DBTITLE 1,Ensure Model Service
# ── Ensure the AI Gateway model service exists (idempotent) ─
from databricks.sdk import WorkspaceClient

ws = WorkspaceClient()

SERVICE_SCHEMA = cfg.get("model_service_schema", "agent_services")
SERVICE_NAME   = cfg.get("model_service_name", "clinfit_agent_llm")
BACKING_MODEL  = cfg.get("model_service_destination", "models/system.ai.llama-4-maverick")
SERVICE_FULL   = f"{CATALOG}.{SERVICE_SCHEMA}.{SERVICE_NAME}"

# 1) Schema (idempotent)
if SERVICE_SCHEMA not in [s.name for s in ws.schemas.list(catalog_name=CATALOG)]:
    ws.schemas.create(catalog_name=CATALOG, name=SERVICE_SCHEMA,
                      comment="AI Gateway model services for the ClinFit-Agent app")
    print(f"  ✓ Created schema {CATALOG}.{SERVICE_SCHEMA}")
else:
    print(f"  ✓ Schema {CATALOG}.{SERVICE_SCHEMA} exists")

# 2) Model service (idempotent) — REST fallback (this SDK version lacks w.ai_gateway)
try:
    ws.api_client.do("GET", f"/api/2.1/unity-catalog/model-services/{SERVICE_FULL}")
    print(f"  ✓ Model service {SERVICE_FULL} exists")
except Exception:
    ws.api_client.do(
        "POST", "/api/2.1/unity-catalog/model-services",
        query={"parent": f"schemas/{CATALOG}.{SERVICE_SCHEMA}", "model_service_id": SERVICE_NAME},
        body={
            "comment": "ClinFit-Agent LLM service — routes to system.ai.llama-4-maverick (owned by us, attachable to Databricks Apps)",
            "config": {
                "routing": {
                    "destinations": [{
                        "name": "primary",
                        "destination_type": "DESTINATION_TYPE_PAY_PER_TOKEN_FOUNDATION_MODEL",
                        "pay_per_token_config": {"model": BACKING_MODEL},
                        "traffic_percentage": 100,
                    }],
                },
            },
        },
    )
    print(f"  ✓ Created model service {SERVICE_FULL}")

# 3) MANAGE grant to the current user — required to attach the service to an app
from databricks.sdk.service import catalog as c
ws.grants.update(
    securable_type="model_service",
    full_name=SERVICE_FULL,
    changes=[c.PermissionsChange(principal=ws.current_user.me().user_name,
                                 add=[c.Privilege.MANAGE])],
)
print(f"  ✓ MANAGE granted to {ws.current_user.me().user_name} (needed to attach service to apps)")

print(f"\nApp LLM service: {SERVICE_FULL}")

# COMMAND ----------

# DBTITLE 1,Build Resources
# MAGIC %md
# MAGIC ## 2. Build App Resources
# MAGIC
# MAGIC Builds the 11 app resources — the same set as the deployed app (mirroring the DAB `databricks.yml`). Resolves the MLflow experiment ID by name, creating it under the project's `experiment/` folder if it doesn't exist yet.

# COMMAND ----------

# DBTITLE 1,Build Resources
# ── Build app resources (same as ehr-agent / databricks.yml) ─
import os
import mlflow
from mlflow.tracking import MlflowClient
from databricks.sdk.service.apps import (
    AppResource,
    AppResourceUcSecurable,
    AppResourceUcSecurableUcSecurableType as UcType,
    AppResourceUcSecurableUcSecurablePermission as UcPerm,
    AppResourceExperiment,
    AppResourceExperimentExperimentPermission as ExpPerm,
    AppResourceSqlWarehouse,
    AppResourceSqlWarehouseSqlWarehousePermission as WhPerm,
)

if not os.path.exists(APP_SOURCE):
    raise FileNotFoundError(f"App source folder not found: {APP_SOURCE}")

# Resolve MLflow experiment by name (created by the agent pipeline).
# Experiment names may be workspace paths (e.g. /Users/<email>/<name>),
# so fall back to a suffix match on active experiments.
exp_name = cfg["experiment_name"]
exp = mlflow.get_experiment_by_name(exp_name)
if exp is None:
    matches = [
        e for e in mlflow.search_experiments()
        if e.lifecycle_stage == "active"
        and (e.name == exp_name or e.name.endswith(f"/{exp_name}"))
    ]
    if not matches:
        # Create the experiment under the project root (config value is a
        # relative path, e.g. experiment/clinfit-agent-experiment).
        full_exp_name = f"{BASE_PATH}/{exp_name}"
        exp_id = mlflow.create_experiment(full_exp_name)
        exp = MlflowClient().get_experiment(exp_id)
        print(f"  ✓ Created MLflow experiment '{full_exp_name}' (id={exp_id})")
    if len(matches) > 1:
        raise ValueError(f"Ambiguous experiment name '{exp_name}': {[e.name for e in matches]}")
    exp = MlflowClient().get_experiment(matches[0].experiment_id)

GOLD_FUNCTIONS = [
    ("overview", "get_patient_overview"),
    ("encounters", "get_patient_encounters"),
    ("conditions", "get_patient_conditions"),
    ("medications", "get_patient_medications"),
    ("procedures", "get_patient_procedures"),
    ("vitals", "get_patient_vitals"),
    ("clinical-ctx", "get_clinical_context"),
]

def uc(full_name, permission, securable_type=None):
    return AppResourceUcSecurable(
        securable_full_name=full_name,
        securable_type=securable_type,
        permission=permission,
    )

# NOTE: resources are plain JSON sent via REST — the Apps API REQUIRES an explicit
# securable_type MODEL_SERVICE on the model service; the SDK enum predates that type,
# and an untyped securable fails with a misleading 'needs MANAGE' PermissionDenied.
def ucs(name, full, stype, perm):
    return {"name": name,
            "uc_securable": {"securable_full_name": full,
                             "securable_type": stype,
                             "permission": perm}}

app_resources = [
    # 1. AI Gateway model service (LLM) — typed MODEL_SERVICE is REQUIRED
    ucs("serving-endpoint", SERVING_ENDPOINT, "MODEL_SERVICE", "EXECUTE"),
    # 2. MLflow experiment
    {"name": "app-experiment",
     "experiment": {"experiment_id": exp.experiment_id, "permission": "CAN_EDIT"}},
] + [
    # 3–9. Gold UC functions (agent tools; resource names must be 2–30 chars)
    ucs(f"gold-function-{s}", f"{GOLD}.{fn}", "FUNCTION", "EXECUTE")
    for s, fn in GOLD_FUNCTIONS
] + [
    # 10. Gold table
    ucs("gold-table-patient-overview", f"{GOLD}.patient_overview", "TABLE", "SELECT"),
    # 11. SQL warehouse
    {"name": "sql-warehouse",
     "sql_warehouse": {"id": WAREHOUSE_ID, "permission": "CAN_USE"}},
]

print(f"App resources ({len(app_resources)}):")
for r in app_resources:
    kind = [k for k in ("uc_securable", "experiment", "sql_warehouse") if k in r][0]
    print(f"  ✓ {r['name']:32s} {kind}: {r[kind]}")

# COMMAND ----------

# DBTITLE 1,Create or Reuse App
# MAGIC %md
# MAGIC ## 3. Create (or reuse) and Start the App
# MAGIC
# MAGIC `create_and_wait` deploys the app from the snapshot source and waits until the deployment finishes. If the app already exists, it is reused (app names cannot be renamed).

# COMMAND ----------

# DBTITLE 1,Create or Reuse App
# ── Create or reuse the app ─────────────────────────────────
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.apps import AppDeployment

ws = WorkspaceClient()

def app_state():
    a = ws.apps.get(APP_NAME)
    return a.app_status.state.value if a.app_status else "UNKNOWN"

existing = next((a for a in ws.apps.list() if a.name == APP_NAME), None)

if existing is None:
    print(f"Creating app '{APP_NAME}' (snapshot source: {APP_SOURCE})...")
    # Raw REST create: the SDK App resource can't express securable_type MODEL_SERVICE.
    # NOTE: REST create does NOT deploy the source — deploy_and_wait below does.
    ws.api_client.do("POST", "/api/2.0/apps", body={
        "name": APP_NAME,
        "description": APP_DESCRIPTION,
        "default_source_code_path": APP_SOURCE,
        "compute_size": "MEDIUM",
        "resources": app_resources,
    })
    print("  ✓ App created. Deploying source snapshot...")
    ws.apps.deploy_and_wait(app_name=APP_NAME,
                            app_deployment=AppDeployment(source_code_path=APP_SOURCE))
    print("  ✓ Source deployed.")
else:
    print(f"App '{APP_NAME}' already exists — reusing it.")
    # Keep resources in sync (stop → patch → start when the resource set differs)
    have = {r.name for r in (existing.resources or [])}
    want = {r["name"] for r in app_resources}
    # Detect experiment-ID changes (resource names alone don't catch value updates)
    have_exp = next((r.experiment.experiment_id for r in (existing.resources or [])
                     if r.name == "app-experiment" and r.experiment), None)
    want_exp = next((r["experiment"]["experiment_id"] for r in app_resources
                     if r.get("name") == "app-experiment" and "experiment" in r), None)
    if have != want or have_exp != want_exp:
        if app_state() == "RUNNING":
            ws.apps.stop_and_wait(APP_NAME)
        ws.api_client.do("PATCH", f"/api/2.0/apps/{APP_NAME}",
                         body={"resources": app_resources})
        ws.apps.start_and_wait(APP_NAME)
        print(f"  ✓ Resources synced ({len(app_resources)}).")
    else:
        print("  Resources already in sync.")

# Ensure it is running (deploy the snapshot if the app has no deployment yet)
if app_state() != "RUNNING":
    print(f"App state is {app_state()} — starting...")
    try:
        ws.apps.start_and_wait(APP_NAME)
    except Exception as e:
        if "ACTIVE state" in str(e):
            print("  App is already active — no start needed.")
        else:
            raise
    if app_state() != "RUNNING":
        print("  No running deployment — deploying source snapshot...")
        ws.apps.deploy_and_wait(app_name=APP_NAME,
                                app_deployment=AppDeployment(source_code_path=APP_SOURCE))

app = ws.apps.get(APP_NAME)
print("=" * 60)
print("APP DEPLOYED")
print("=" * 60)
print(f"  Name:     {app.name}")
print(f"  Status:   {app.app_status.state.value}")
print(f"  URL:      {app.url}")
print(f"  Source:   {app.default_source_code_path}")
print(f"  Resources: {len(app.resources or [])}")

# COMMAND ----------

# DBTITLE 1,Redeploy (Optional)
# MAGIC %md
# MAGIC ## 4. Redeploy After Source Changes (optional)
# MAGIC
# MAGIC The app runs in snapshot mode — it reads the workspace source live. After editing files in `clinfit-agent/`, set `REDEPLOY = True` and re-run this cell to stop → start the app and pick up the changes.

# COMMAND ----------

# DBTITLE 1,Redeploy
# ── Redeploy (stop → start re-reads the snapshot source) ───
REDEPLOY = False  # Set True to pick up source code changes

if REDEPLOY:
    print(f"Stopping '{APP_NAME}'...")
    ws.apps.stop_and_wait(APP_NAME)
    print("  ✓ Stopped.")
    print(f"Starting '{APP_NAME}'...")
    ws.apps.start_and_wait(APP_NAME)
    print("  ✓ Started.")
    app = ws.apps.get(APP_NAME)
    print(f"  Status: {app.app_status.state.value}")
    print(f"  URL:    {app.url}")
else:
    print("REDEPLOY = False — nothing to do. Set True and re-run to stop/start the app.")

# COMMAND ----------

# DBTITLE 1,Verify
# MAGIC %md
# MAGIC ## 5. Verify
# MAGIC
# MAGIC Confirms the app is running with the expected name, URL, source path, and full resource set.

# COMMAND ----------

# DBTITLE 1,Verify
# ── Verify app ───────────────────────────────────────────────
import json

app = ws.apps.get(APP_NAME)
state = app.app_status.state.value if app.app_status else "UNKNOWN"
resources = app.resources or []

print("=" * 60)
print("VERIFICATION")
print("=" * 60)
print(f"  App:        {app.name} {'✓' if state == 'RUNNING' else '✗ (' + state + ')'}")
print(f"  URL:        {app.url}")
print(f"  Source:     {app.default_source_code_path}")
print(f"  Compute:    {app.compute_size}")
print(f"  SP:         {app.service_principal_name}")
print(f"  Resources:  {len(resources)} / {len(app_resources)} expected")

names = {r.name for r in resources}
for r in app_resources:
    print(f"    {'✓' if r['name'] in names else '✗ MISSING'} {r['name']}")

assert state == "RUNNING", f"App is not RUNNING: {state}"
assert len(resources) == len(app_resources), "Resource count mismatch"
print("\nclinfit-agent app is live. 🚀")