# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,ClinFit Agent App Create and Deploy
# MAGIC %md
# MAGIC # ClinFit-Agent App — Create & Deploy
# MAGIC
# MAGIC Programmatically creates and deploys the **ClinFit-Agent** Databricks App from the bundled DAB project (`clinfit-agent/`) using the **Databricks Python SDK**.
# MAGIC
# MAGIC > The Databricks CLI is not supported from notebook shells on serverless compute, so this notebook uses the SDK (`w.apps.*`) instead of `databricks bundle deploy`.
# MAGIC
# MAGIC * Snapshot mode: every run deploys a fresh snapshot of `/Workspace/.../clinfit-agent/` (includes `app.yaml` + DAB `databricks.yml`)
# MAGIC * Config-driven (idempotent): `app.yaml` + `databricks.yml` are **rendered from `*.template` files** (step 1a) from `config.yaml` on every run — no environment value (app name, catalog, schemas, model service, backing model, experiment) is hardcoded in the app folder
# MAGIC * Compute: `app_compute_size` from config (default MEDIUM)
# MAGIC * Resources (11): AI Gateway model service (EXECUTE), MLflow experiment (CAN_EDIT), 7 UC tool functions from the tools schema (EXECUTE), gold `patient_overview` table (SELECT), SQL warehouse (CAN_USE)
# MAGIC
# MAGIC **Idempotent create-or-update (safe for job runs):**
# MAGIC * App missing → created, started, and deployed.
# MAGIC * App exists → description, compute size, source path, and all 11 resources (names **and** values) are compared with this notebook's config; any drift is patched in place. The latest source is then always redeployed.
# MAGIC * `recreate_app` widget / job parameter (default `false`) → when `true`, an existing app is deleted and rebuilt from scratch (new service principal; same URL since it is derived from the name).
# MAGIC * Model service → created if missing; routing is updated if the backing model differs from config.
# MAGIC
# MAGIC **Prerequisites:** `1.Environment-Setup` run, gold tables + UC functions created (pipeline job), and `clinfit-agent/` source folder present.

# COMMAND ----------

# DBTITLE 1,Load Config
# MAGIC %md
# MAGIC ## 1. Load Config
# MAGIC
# MAGIC All app settings come from `config.yaml` (`app_name`, `serving_endpoint`, `experiment_name`, catalog/schemas, `warehouse_id`) — so deploying to a new workspace (e.g. Academy) only requires editing the config.

# COMMAND ----------

# DBTITLE 1,Load Config
# ── Load config ───────────────────────────────────────────
# Notebook lives in <project>/notebooks/, so shared setup/config are one level up
%pip install -r ../setup/requirements.txt -q
import sys, importlib
sys.path.insert(0, "../setup")
if 'setup' in sys.modules:
    importlib.reload(sys.modules['setup'])
from setup import init
init()  # Injects CATALOG, GOLD, TOOLS, BASE_PATH (= project root), WAREHOUSE_ID, etc.

# ── App configuration (from config.yaml) ──────────────────
APP_NAME = cfg.get("app_name", "clinfit-agent")
# From config.yaml (app_description) — rendered into databricks.yml too, so the
# DAB description and the live app description stay identical. First run after
# this change patches the existing app's description to match (one-time reconcile).
APP_DESCRIPTION = cfg.get("app_description", "clinfit-agent: Clinical reasoning and fitness assessment from MIMIC-IV EHRs")
APP_SOURCE = f"{BASE_PATH}/{APP_NAME}"          # DAB project folder (app.yaml + databricks.yml + source) — derived from app_name
APP_COMPUTE_SIZE = cfg.get("app_compute_size", "MEDIUM")

# Job parameter / widget: "true" deletes an existing app and rebuilds it from scratch
dbutils.widgets.dropdown("recreate_app", "false", ["false", "true"], "Recreate app if it exists")
RECREATE_APP = dbutils.widgets.get("recreate_app").strip().lower() == "true"

print(f"App name:        {APP_NAME}")
print(f"App source:      {APP_SOURCE}")
print(f"Compute size:    {APP_COMPUTE_SIZE}")
print(f"Recreate app:    {RECREATE_APP}")
SERVING_ENDPOINT = f"{CATALOG}.{cfg['model_service_schema']}.{cfg['model_service_name']}"
print(f"Serving endpoint:{SERVING_ENDPOINT}")
print(f"Experiment:      {cfg['experiment_name']}")
print(f"Gold schema:     {GOLD}")
print(f"Warehouse ID:    {WAREHOUSE_ID}")

# COMMAND ----------

# DBTITLE 1,Render App Source from Templates
# MAGIC %md
# MAGIC ## 1a. Render App Source from Templates
# MAGIC
# MAGIC `app.yaml`, `databricks.yml`, and `chat.html` in the app source folder are **generated files** — every environment value flows in from `config.yaml` via the bundled `*.template` files, exactly like the dashboard's template pattern. Rendered on every run **before deploy** (idempotent — skipped if unchanged), so renaming anything in `config.yaml` (app name, display name, catalog, schemas, model service, backing model, experiment) propagates automatically, and a fresh workspace needs zero manual edits to the app folder.
# MAGIC
# MAGIC | Token | Replaced with (from `config.yaml`) |
# MAGIC | --- | --- |
# MAGIC | `{{app_name}}` / `{{app_name_underscore}}` | `app_name` (hyphen / underscore form) |
# MAGIC | `{{app_display_name}}` | `app_display_name` — UI branding in chat.html (title, wordmark, welcome, footer) |
# MAGIC | `{{catalog}}` | `catalog` |
# MAGIC | `{{gold_schema}}` / `{{tools_schema}}` | `schemas.gold` / `schemas.tools` |
# MAGIC | `{{model_service_schema}}` / `{{model_service_name}}` | the AI Gateway model service |
# MAGIC | `{{backing_model}}` | `model_service_destination` — change to swap LLMs |
# MAGIC | `{{experiment_name}}` | `experiment_name` (basename — the DAB resource name) |
# MAGIC | `{{app_description}}` | `app_description` |

# COMMAND ----------

# DBTITLE 1,Render App Source from Templates
# ── Render app.yaml / databricks.yml from templates (idempotent) ──
# Templates keep environment values out of the app source folder; every
# run re-renders the two files from config.yaml before the deploy below.
import os
import yaml

APP_TOKENS = {
    "{{app_name}}": cfg["app_name"],                                 # clinfit-agent
    "{{app_name_underscore}}": cfg["app_name"].replace("-", "_"),   # clinfit_agent
    "{{app_display_name}}": cfg.get("app_display_name", cfg["app_name"]),  # ClinFit Agent — UI branding
    "{{catalog}}": CATALOG,                                          # healthcare
    "{{gold_schema}}": GOLD_SCHEMA,                                  # bare schema names (no catalog)
    "{{tools_schema}}": TOOLS_SCHEMA,
    "{{warehouse_id}}": WAREHOUSE_ID,  # injected by setup.init() — config.yaml `warehouse_id` else auto-detected
    "{{model_service_schema}}": cfg["model_service_schema"],
    "{{model_service_name}}": cfg["model_service_name"],
    "{{experiment_name}}": cfg["experiment_name"].split("/")[-1],    # basename — DAB resource name
    "{{backing_model}}": cfg.get("model_service_destination", "models/system.ai.llama-4-maverick"),
    "{{app_description}}": APP_DESCRIPTION,
}

RENDERED_FILES = ["app.yaml", "databricks.yml", "chat.html"]   # <file>.template → <file>, inside APP_SOURCE

for _rel in RENDERED_FILES:
    _tpl_path = os.path.join(APP_SOURCE, f"{_rel}.template")
    _out_path = os.path.join(APP_SOURCE, _rel)
    if not os.path.exists(_tpl_path):
        raise FileNotFoundError(f"Template missing: {_tpl_path} — restore it from the repo.")
    with open(_tpl_path) as f:
        _tpl = f.read()
    _rendered = _tpl
    for _tok, _val in APP_TOKENS.items():
        _rendered = _rendered.replace(_tok, str(_val))
    assert "{{" not in _rendered, f"unresolved token in {_rel}.template"
    if _rel.endswith((".yml", ".yaml")):
        yaml.safe_load(_rendered)  # rendered YAML must parse (chat.html is not YAML)
    if os.path.exists(_out_path):
        with open(_out_path) as f:
            if f.read() == _rendered:
                print(f"  ✓ {_rel} up to date (no config drift)")
                continue
    with open(_out_path, "w") as f:
        f.write(_rendered)
    print(f"  ✓ rendered {_rel} from {_rel}.template")

print("\nApp source rendered from config.yaml — app.yaml / databricks.yml are generated files.")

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

# 2) Model service (create or update) — REST fallback (this SDK version lacks w.ai_gateway)
from databricks.sdk.errors import NotFound

SERVICE_API = f"/api/2.1/unity-catalog/model-services/{SERVICE_FULL}"
WANT_ROUTING = {
    "destinations": [{
        "name": "primary",
        "destination_type": "DESTINATION_TYPE_PAY_PER_TOKEN_FOUNDATION_MODEL",
        "pay_per_token_config": {"model": BACKING_MODEL},
        "traffic_percentage": 100,
    }],
}

try:
    svc = ws.api_client.do("GET", SERVICE_API)
except NotFound:          # only "missing" triggers create; other errors (e.g. permissions) surface
    svc = None

if svc is None:
    ws.api_client.do(
        "POST", "/api/2.1/unity-catalog/model-services",
        query={"parent": f"schemas/{CATALOG}.{SERVICE_SCHEMA}", "model_service_id": SERVICE_NAME},
        body={
            "comment": f"ClinFit-Agent LLM service — routes to {BACKING_MODEL} (owned by us, attachable to Databricks Apps)",
            "config": {"routing": WANT_ROUTING},
        },
    )
    print(f"  ✓ Created model service {SERVICE_FULL} → {BACKING_MODEL}")
else:
    dests = ((svc.get("config") or {}).get("routing") or {}).get("destinations") or []
    have_models = [(d.get("pay_per_token_config") or {}).get("model")
                   for d in dests if not d.get("is_deleted")]
    if have_models != [BACKING_MODEL]:
        ws.api_client.do("PATCH", SERVICE_API,
                         query={"update_mask": "config.routing"},
                         body={"config": {"routing": WANT_ROUTING}})
        print(f"  ✓ Updated model service routing {have_models} → [{BACKING_MODEL}]")
    else:
        print(f"  ✓ Model service {SERVICE_FULL} exists and routes to {BACKING_MODEL}")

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

# DBTITLE 1,Ensure Tool Functions & Eval Log
# MAGIC %md
# MAGIC ## 1c. Ensure UC Tool Functions & Evaluation Log
# MAGIC
# MAGIC Runs as the **first post-pipeline task**: `etl_pipeline` (this job's first task) has just built the gold tables, so the 7 UC tool functions can now be created/replaced (idempotent) in the dedicated **tools schema** — they are the app's tools, and the app resources below grant EXECUTE on them. On a fresh workspace this is what actually creates them (0.Environment-Setup skips function creation when the gold layer isn't built yet).
# MAGIC
# MAGIC Also ensures the evaluation log table exists (appended by the `agent_evaluation` task, read by the dashboard).
# MAGIC

# COMMAND ----------

# DBTITLE 1,Ensure Tool Functions & Eval Log
# ── Ensure the UC tool functions + evaluation log (idempotent) ─
# etl_pipeline has just built the gold tables, so the function bodies'
# references now resolve. Same logic as 0.Environment-Setup's tool-functions
# cell: {TOOLS} / {GOLD} / {AGENT_EVAL_LOG} placeholders from config.yaml.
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
    # Drop full-line comments first, then split on ';' outside quoted strings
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
    for stmt in statements:
        spark.sql(stmt)
    print(f"  ✓ {label}: {len(statements)} statement(s) ({rel_path})")

run_setup_sql("tools/gold_functions.sql", f"UC tool functions -> {TOOLS}")
run_setup_sql("setup/agent_eval_log.sql", f"{AGENT_EVAL_LOG} table")

# Fail fast if the functions didn't land (the app resources below need them)
spark.sql(f"USE CATALOG {CATALOG}")  # SHOW USER FUNCTIONS needs the catalog current
_fns = [r["function"] for r in spark.sql(f"SHOW USER FUNCTIONS IN {TOOLS_SCHEMA}").collect()]
assert len(_fns) >= 7, f"expected >=7 tool functions in {TOOLS}, found {len(_fns)}: {_fns}"
print(f"Tool functions ready in {TOOLS}: {len(_fns)}")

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
        ws.workspace.mkdirs(os.path.dirname(full_exp_name))
        exp_id = mlflow.create_experiment(full_exp_name)
        exp = MlflowClient().get_experiment(exp_id)
        print(f"  ✓ Created MLflow experiment '{full_exp_name}' (id={exp_id})")
    elif len(matches) > 1:
        raise ValueError(f"Ambiguous experiment name '{exp_name}': {[e.name for e in matches]}")
    else:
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
    # 3–9. UC tool functions (agent tools; live in the tools schema; resource names 2–30 chars)
    ucs(f"gold-function-{s}", f"{TOOLS}.{fn}", "FUNCTION", "EXECUTE")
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

# DBTITLE 1,Create or Update App
# MAGIC %md
# MAGIC ## 3. Create or Update, then Deploy the App
# MAGIC
# MAGIC * **Missing** → create via REST (typed `MODEL_SERVICE` resource), start compute.
# MAGIC * **Exists + `recreate_app=true`** → delete, wait until gone, create again (retries while the name is released).
# MAGIC * **Exists** → compare description, compute size, source path, and every resource (name + values) with this notebook's config; on drift: stop → PATCH → start.
# MAGIC * **Always** → wait for any in-flight operation, deploy the latest source snapshot (one retry on transient failure), and wait for `RUNNING`.

# COMMAND ----------

# DBTITLE 1,Create or Update App
# ── Create or update the app, then deploy the latest source ─
import time
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound
from databricks.sdk.service.apps import AppDeployment

ws = WorkspaceClient()
APP_API = f"/api/2.0/apps/{APP_NAME}"
TRANSITIONAL = {"STARTING", "STOPPING", "UPDATING", "DELETING"}

# Desired top-level settings (this notebook's config is the source of truth)
DESIRED = {
    "description": APP_DESCRIPTION,
    "compute_size": APP_COMPUTE_SIZE,
    "default_source_code_path": APP_SOURCE,
}

def norm(v):
    """Normalize values for comparison (workspace paths may or may not carry /Workspace)."""
    s = "" if v is None else str(v)
    return s[len("/Workspace"):] if s.startswith("/Workspace/") else s

def get_app():
    """Raw app JSON (keeps MODEL_SERVICE typing the SDK model can't express), or None."""
    try:
        return ws.api_client.do("GET", APP_API)
    except NotFound:
        return None

def states(a):
    return ((a.get("compute_status") or {}).get("state", "UNKNOWN"),
            (a.get("app_status") or {}).get("state", "UNKNOWN"))

def wait_for(pred, desc, timeout=900, every=10):
    t0 = time.time()
    while True:
        a = get_app()
        if pred(a):
            return a
        if time.time() - t0 > timeout:
            raise TimeoutError(f"Timed out waiting for {desc}; last state: {states(a) if a else 'absent'}")
        time.sleep(every)

def settled(a):
    """No compute transition and no in-flight deployment."""
    if a is None:
        return True
    pending = ((a.get("pending_deployment") or {}).get("status") or {}).get("state")
    return states(a)[0] not in TRANSITIONAL and pending != "IN_PROGRESS"

def field_drift(a):
    return {k: (a.get(k), v) for k, v in DESIRED.items() if norm(a.get(k)) != norm(v)}

def resource_drift(a):
    """Compare resources by name AND value (only the keys this notebook sets)."""
    have = {r["name"]: r for r in (a.get("resources") or [])}
    want = {r["name"]: r for r in app_resources}
    diffs = []
    for n in sorted(set(have) | set(want)):
        if n not in have:
            diffs.append(f"+ {n} (missing)")
        elif n not in want:
            diffs.append(f"- {n} (not in config)")
        else:
            for kind, spec in want[n].items():
                if kind == "name":
                    continue
                cur = have[n].get(kind) or {}
                bad = {k: (cur.get(k), v) for k, v in spec.items() if norm(cur.get(k)) != norm(v)}
                if bad:
                    diffs.append(f"~ {n}: {bad}")
    return diffs

def create_app():
    # Raw REST create: the SDK App resource can't express securable_type MODEL_SERVICE.
    body = {"name": APP_NAME, **DESIRED, "resources": app_resources}
    for attempt in range(1, 11):          # retry while a just-deleted name is being released
        try:
            ws.api_client.do("POST", "/api/2.0/apps", body=body)
            return
        except Exception as e:
            msg = str(e).lower()
            if attempt < 10 and ("already exists" in msg or "is being deleted" in msg or "conflict" in msg):
                print(f"  Name not yet available (attempt {attempt}/10) — retrying in 30s...")
                time.sleep(30)
                continue
            raise

app = get_app()

# 1) Optional full recreate
if app is not None and RECREATE_APP:
    print(f"recreate_app=true → deleting existing app '{APP_NAME}'...")
    wait_for(settled, "in-flight operations before delete")
    ws.apps.delete(APP_NAME)
    wait_for(lambda a: a is None, "app deletion")
    print("  ✓ Deleted.")
    app = None

# 2) Create or reconcile
if app is None:
    print(f"Creating app '{APP_NAME}' (source: {APP_SOURCE})...")
    create_app()
    print("  ✓ App created.")
else:
    fd, rd = field_drift(app), resource_drift(app)
    if fd or rd:
        print(f"App '{APP_NAME}' exists — config drift detected:")
        for k, (cur, want) in fd.items():
            print(f"  ~ {k}: {cur!r} → {want!r}")
        for d in rd:
            print(f"  {d}")
        app = wait_for(settled, "in-flight operations before update")
        if states(app)[0] == "ACTIVE":
            print("  Stopping app to apply settings...")
            ws.apps.stop_and_wait(APP_NAME)
        ws.api_client.do("PATCH", APP_API,
                         body={**{k: v for k, v in DESIRED.items() if k in fd},
                               "resources": app_resources})
        print(f"  ✓ App settings updated ({len(fd)} field(s), {len(rd)} resource change(s)).")
    else:
        print(f"App '{APP_NAME}' exists — settings and all {len(app_resources)} resources match config.")

# 3) Ensure compute is ACTIVE
app = wait_for(settled, "app compute to settle")
if states(app)[0] != "ACTIVE":
    print(f"Compute is {states(app)[0]} — starting...")
    try:
        ws.apps.start_and_wait(APP_NAME)
    except Exception as e:
        if "ACTIVE state" not in str(e):
            raise
    app = wait_for(lambda a: a and states(a)[0] == "ACTIVE", "compute ACTIVE")

# 4) Always deploy the latest source snapshot (one retry for transient failures)
for attempt in (1, 2):
    try:
        print(f"Deploying source snapshot (attempt {attempt})...")
        dep = ws.apps.deploy_and_wait(app_name=APP_NAME,
                                      app_deployment=AppDeployment(source_code_path=APP_SOURCE))
        print(f"  ✓ Deployment {dep.deployment_id}: {dep.status.state.value}")
        break
    except Exception as e:
        if attempt == 2:
            raise
        print(f"  Deploy failed ({type(e).__name__}: {str(e)[:200]}) — retrying in 30s...")
        wait_for(settled, "in-flight operations before retry")
        time.sleep(30)

# 5) Wait for the app itself to be RUNNING
app = wait_for(lambda a: a and states(a)[1] in ("RUNNING", "CRASHED"), "app RUNNING", timeout=600)
if states(app)[1] != "RUNNING":
    raise RuntimeError(f"App is {states(app)[1]}: {(app.get('app_status') or {}).get('message')}")

print("=" * 60)
print("APP DEPLOYED")
print("=" * 60)
print(f"  Name:       {app['name']}")
print(f"  Status:     {states(app)[1]} (compute {states(app)[0]})")
print(f"  URL:        {app.get('url')}")
print(f"  Source:     {app.get('default_source_code_path')}")
print(f"  Deployment: {(app.get('active_deployment') or {}).get('deployment_id')}")
print(f"  Resources:  {len(app.get('resources') or [])}")

# COMMAND ----------

# DBTITLE 1,Verify
# MAGIC %md
# MAGIC ## 4. Verify
# MAGIC
# MAGIC Confirms the app is RUNNING, its settings and all resources (names and values) match this notebook's config, and the active deployment succeeded from the expected source path. Any mismatch fails the cell (and the job task).

# COMMAND ----------

# DBTITLE 1,Verify
# ── Verify app against this notebook's config ───────────────────
app = get_app()
assert app is not None, f"App '{APP_NAME}' not found"
compute_state, app_state_ = states(app)
fd, rd = field_drift(app), resource_drift(app)
dep = app.get("active_deployment") or {}
dep_state = (dep.get("status") or {}).get("state")

print("=" * 60)
print("VERIFICATION")
print("=" * 60)
print(f"  App:        {app['name']} {'✓' if app_state_ == 'RUNNING' else '✗ (' + app_state_ + ')'}")
print(f"  Compute:    {app.get('compute_size')} ({compute_state})")
print(f"  URL:        {app.get('url')}")
print(f"  Source:     {app.get('default_source_code_path')}")
print(f"  Deployment: {dep.get('deployment_id')} {dep_state} from {dep.get('source_code_path')}")
print(f"  SP:         {app.get('service_principal_name')}")
print(f"  Settings:   {'✓ match config' if not fd else '✗ ' + str(fd)}")
print(f"  Resources:  {len(app.get('resources') or [])} / {len(app_resources)} expected")
have = {r['name'] for r in app.get('resources') or []}
for r in app_resources:
    print(f"    {'✓' if r['name'] in have else '✗ MISSING'} {r['name']}")
for d in rd:
    print(f"    ✗ {d}")

assert app_state_ == "RUNNING", f"App is not RUNNING: {app_state_}"
assert not fd, f"App settings drift from config: {fd}"
assert not rd, f"App resources drift from config: {rd}"
assert dep_state == "SUCCEEDED" and norm(dep.get("source_code_path")) == norm(APP_SOURCE), \
    f"Active deployment not from {APP_SOURCE}: {dep_state} / {dep.get('source_code_path')}"
print("\nclinfit-agent app is live and matches config.")