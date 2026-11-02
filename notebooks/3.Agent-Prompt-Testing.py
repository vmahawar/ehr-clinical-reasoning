# Databricks notebook source
# DBTITLE 1,Overview
# MAGIC %md
# MAGIC # ClinFit-Agent — Prompt Testing Notebook
# MAGIC
# MAGIC This notebook contains sample prompts for testing the **ClinFit-Agent** clinical reasoning agent (multi-agent system for clinical reasoning and fitness assessment from MIMIC-IV EHRs).
# MAGIC
# MAGIC The agent is deployed as the clinfit-agent Databricks App — created by `2.Agent-App-Create-and-Deploy` (which prints the live URL). The agent routes through the config-driven AI Gateway model service (currently Llama 4 Maverick — swap via `model_service_destination` in config.yaml) with a manual tool-calling loop to query pre-aggregated MIMIC-IV gold tables via Unity Catalog functions.
# MAGIC
# MAGIC This notebook is fully self-contained: it calls the LLM via the Databricks AI Gateway and the UC tool functions (tools schema) via Spark SQL directly — no HTTP access to the app needed. The 5 test prompts come from `setup/prompts.yaml` — the single source shared with `4.Agent-Evaluation`, so interactive testing and evaluation always test the same prompts.
# MAGIC
# MAGIC ### Available Agent Tools
# MAGIC | Tool | Description |
# MAGIC | --- | --- |
# MAGIC | `list_all_patients` | List all 100 patients with summary counts |
# MAGIC | `get_patient_overview` | Demographics + encounter/condition/med/procedure counts |
# MAGIC | `get_patient_encounters` | Encounters by care setting (General/ED/ICU) |
# MAGIC | `get_patient_conditions` | Diagnoses with ICD-10 codes |
# MAGIC | `get_patient_medications` | Medication history |
# MAGIC | `get_patient_procedures` | Procedures across settings |
# MAGIC | `get_patient_vitals` | Vital signs summary (avg/min/max) |
# MAGIC | `get_clinical_context` | Comprehensive clinical context |
# MAGIC
# MAGIC ### How to Use
# MAGIC 1. Run the **Setup** cell to define the `ask_agent()` helper
# MAGIC 2. Run any prompt cell to send a test prompt to the agent and print the response
# MAGIC 3. Prompts are ordered from simple (single tool) to complex (multi-tool reasoning)

# COMMAND ----------

# DBTITLE 1,Setup — ask_agent() helper
import json
import re
import requests
import mlflow
import functools
from databricks.sdk import WorkspaceClient

# --- LLM client (Databricks AI Gateway via requests) --------------------
_ws = WorkspaceClient()
_auth = _ws.config.authenticate()
_host = _ws.config.host.rstrip("/")
_LLM_URL = f"{_host}/ai-gateway/mlflow/v1/chat/completions"
# Model + schemas from config.yaml (fall back to the anchored defaults if setup/ is
# not importable). setup/ lives one level up from notebooks/. The LLM is routed
# through the same AI Gateway model service the deployed app uses
# ({catalog}.{model_service_schema}.{model_service_name}) — swapping the backing
# model in config.yaml changes the app and this notebook together.
try:
    import sys as _sys
    if "setup" not in _sys.modules:
        _sys.path.insert(0, "../setup")
    from setup import _load_config as _cfg
    _cfgd = _cfg()
    GOLD = f"{_cfgd['catalog']}.{_cfgd['schemas']['gold']}"      # gold tables
    TOOLS = f"{_cfgd['catalog']}.{_cfgd['schemas']['tools']}"   # UC tool functions
    MODEL = f"{_cfgd['catalog']}.{_cfgd['model_service_schema']}.{_cfgd['model_service_name']}"
    AGENT_NAME = _cfgd.get("app_name", "clinfit-agent")
except Exception:
    GOLD, TOOLS = "healthcare.clinfit_agent_gold", "healthcare.clinfit_agent_tools"
    MODEL = "healthcare.agent_services.clinfit_agent_llm"
    AGENT_NAME = "clinfit-agent"

# --- Test prompts (setup/prompts.yaml — shared with 4.Agent-Evaluation) ----
from setup import load_prompts
PROMPTS = load_prompts()
print(f"Loaded {len(PROMPTS)} test prompts from setup/prompts.yaml")

def _llm_chat(messages):
    """Call the LLM via Databricks AI Gateway and return the content string."""
    resp = requests.post(
        _LLM_URL,
        headers={**_auth, "Content-Type": "application/json"},
        json={"model": MODEL, "messages": messages, "max_tokens": 4096, "temperature": 0.3},
        timeout=120,
    )
    resp.raise_for_status()
    return resp.json()["choices"][0]["message"]["content"] or ""

# --- Tool functions (call UC tool functions in the tools schema) ----------
def _call_uc(func_name, patient_id):
    """Call a UC tool function (tools schema) and return the JSON result string."""
    row = spark.sql(f"SELECT {TOOLS}.{func_name}('{patient_id}') AS r").collect()[0]
    return row["r"] if row["r"] else json.dumps([])

def list_all_patients():
    df = spark.sql(f"""
        SELECT patient_id, gender, birth_date, mimic_id,
               encounter_count, condition_count, medication_count, procedure_count
        FROM {GOLD}.patient_overview
        ORDER BY encounter_count DESC
    """)
    rows = [{c: r[c] for c in df.columns} for r in df.collect()]
    return json.dumps(rows[:100], indent=2, default=str)

def get_patient_overview(pid):     return _call_uc("get_patient_overview", pid)
def get_patient_demographics(pid): return _call_uc("get_patient_overview", pid)
def get_patient_encounters(pid):   return _call_uc("get_patient_encounters", pid)
def get_patient_conditions(pid):   return _call_uc("get_patient_conditions", pid)
def get_patient_medications(pid):   return _call_uc("get_patient_medications", pid)
def get_patient_procedures(pid):   return _call_uc("get_patient_procedures", pid)
def get_patient_vitals(pid):       return _call_uc("get_patient_vitals", pid)
def get_patient_vital_signs(pid): return _call_uc("get_patient_vitals", pid)
def get_clinical_context(pid):     return _call_uc("get_clinical_context", pid)

def build_clinical_context(pid):
    sections = {}
    for key, fn in [("overview", get_patient_overview), ("encounters", get_patient_encounters),
                    ("conditions", get_patient_conditions), ("medications", get_patient_medications),
                    ("procedures", get_patient_procedures), ("vitals", get_patient_vitals),
                    ("clinical_context", get_clinical_context)]:
        sections[key] = json.loads(fn(pid))
    return json.dumps(sections, indent=2, default=str)

TOOL_REGISTRY = {
    "list_all_patients":        {"func": list_all_patients,        "description": "List all 100 patients with demographics and encounter/condition/medication/procedure counts.", "params": {}},
    "get_patient_overview":     {"func": get_patient_overview,   "description": "Retrieve demographics and summary counts for a specific patient.", "params": {"patient_id": "string"}},
    "get_patient_demographics": {"func": get_patient_demographics, "description": "Alias for get_patient_overview.", "params": {"patient_id": "string"}},
    "get_patient_encounters":   {"func": get_patient_encounters, "description": "Retrieve encounter summary for a patient by care setting (General, ED, ICU).", "params": {"patient_id": "string"}},
    "get_patient_conditions":   {"func": get_patient_conditions, "description": "Retrieve all diagnoses/conditions for a patient.", "params": {"patient_id": "string"}},
    "get_patient_medications":  {"func": get_patient_medications, "description": "Retrieve medication history for a patient.", "params": {"patient_id": "string"}},
    "get_patient_procedures":   {"func": get_patient_procedures, "description": "Retrieve all procedures for a patient across all care settings.", "params": {"patient_id": "string"}},
    "get_patient_vitals":       {"func": get_patient_vitals,     "description": "Retrieve vital signs summary for a patient.", "params": {"patient_id": "string"}},
    "get_patient_vital_signs":  {"func": get_patient_vital_signs, "description": "Alias for get_patient_vitals.", "params": {"patient_id": "string"}},
    "get_clinical_context":     {"func": get_clinical_context,   "description": "Retrieve comprehensive clinical context with total encounters, distinct diagnoses, medications, and procedures.", "params": {"patient_id": "string"}},
    "build_clinical_context":   {"func": build_clinical_context, "description": "Build full structured clinical context combining all gold layer data for a patient.", "params": {"patient_id": "string"}},
}

# --- System prompt (mirrors agent.py) ------------------------------------
_tool_lines = []
for _n, _m in TOOL_REGISTRY.items():
    _p = ", ".join(f"{k}: {v}" for k, v in _m["params"].items())
    _tool_lines.append(f"  - {_n}({_p}) -- {_m['description']}")

SYSTEM_PROMPT = (
    f"You are {AGENT_NAME}, an autonomous clinical reasoning assistant\n"
    "for longitudinal patient fitness assessment and health deterioration\n"
    "prediction from MIMIC-IV electronic health records.\n\n"
    "Your capabilities:\n"
    "1. QUERY CLINICAL DATA - Use your tools to retrieve patient demographics,\n"
    "   encounter timelines, diagnoses (ICD-10), medications, procedures,\n"
    "   vital signs, and lab results across general, ED, and ICU settings.\n"
    "2. BUILD CLINICAL CONTEXT - Use build_clinical_context for a comprehensive\n"
    "   structured summary of a patient clinical trajectory.\n"
    "3. ASSESS FITNESS - Evaluate physiological fitness based on vital sign\n"
    "   trends, multi-morbidity patterns, and medication complexity.\n"
    "4. IDENTIFY DETERIORATION - Detect health deterioration from rising\n"
    "   emergency visits, worsening vitals, and accumulating conditions.\n\n"
    "Guidelines:\n"
    "- Always start by listing available tables or patients.\n"
    "- When analyzing a specific patient, use build_clinical_context first.\n"
    "- Present findings in a structured format with citations from the data.\n"
    "- Flag potential concerns that warrant clinical attention.\n"
    "\n\n## AVAILABLE TOOLS\n\n"
    "You have access to the following tools. When you need to call a tool,\n"
    "output ONLY a tool-call block in this exact format with no other text:\n\n"
    "10100\n"
    '{"name": "tool_name", "arguments": {"param": "value"}}\n'
    "10101\n\n"
    "After you output a tool call, the system will execute it and return\n"
    "the result. Then continue your analysis. You can call multiple tools\n"
    "in sequence. When you have all the information you need, provide your\n"
    "final clinical assessment WITHOUT any tool-call blocks.\n\n"
    "Tools:\n" + "\n".join(_tool_lines) + "\n"
)

_TOOL_CALL_RE = re.compile(r'10100\s*(\{.*?\})\s*10101', re.DOTALL)

# --- MLflow tracking (same experiment as the deployed app) ----------------
# Resolves the experiment from config.yaml (suffix match, same logic as
# 2.Agent-App-Create-and-Deploy). Runs from this notebook are tagged so they're
# distinguishable from the live app's runs in the experiment.
mlflow.set_tracking_uri("databricks")
try:
    from setup import _load_config  # same loader as init(): {app_name} placeholders resolved
    _EXP_NAME = _load_config()["experiment_name"]
except Exception:
    _EXP_NAME = "experiment/clinfit-agent-experiment"
_exp = mlflow.get_experiment_by_name(_EXP_NAME)
if _exp is None:
    _cands = [e for e in mlflow.search_experiments()
              if e.lifecycle_stage == "active"
              and (e.name == _EXP_NAME or e.name.endswith("/" + _EXP_NAME))]
    if _cands:
        _exp = _cands[0]
if _exp:
    mlflow.set_experiment(experiment_id=_exp.experiment_id)
    print("MLflow experiment: " + _exp.name + " (id=" + str(_exp.experiment_id) + ")")
else:
    print("WARNING: MLflow experiment '" + _EXP_NAME + "' not found — runs will log to the default experiment.")


def _track_notebook_run(func):
    """Decorator: log each ask_agent call to MLflow tagged as notebook-sourced."""
    @functools.wraps(func)
    def wrapper(prompt, print_response=True):
        with mlflow.start_run(nested=True):
            mlflow.set_tag("source", "notebook")
            mlflow.set_tag("run_origin", "3.Agent-Prompt-Testing")
            mlflow.log_param("model", MODEL)
            mlflow.log_param("prompt", prompt[:1000])
            result = func(prompt, print_response=False)
            mlflow.log_text(result, "outputs/final_output.txt")
            if print_response:
                print(result)
            return result
    return wrapper


def _execute_tool(name, arguments):
    if name not in TOOL_REGISTRY:
        return json.dumps({"error": f"Unknown tool: {name}"})
    try:
        return TOOL_REGISTRY[name]["func"](**arguments)
    except Exception as exc:
        return json.dumps({"error": f"Tool '{name}' failed: {exc}"})

@_track_notebook_run
def ask_agent(prompt: str, print_response: bool = True) -> str:
    """Send a prompt to the ClinFit agent (direct LLM + tool loop, no HTTP)."""
    conversation = [{"role": "system", "content": SYSTEM_PROMPT},
                    {"role": "user", "content": prompt}]
    MAX_TOOL_ROUNDS = 8
    for _ in range(MAX_TOOL_ROUNDS):
        content = _llm_chat(conversation)
        tool_calls = _TOOL_CALL_RE.findall(content)
        if not tool_calls:
            if print_response:
                print(content)
            return content
        conversation.append({"role": "assistant", "content": content})
        for tc_json in tool_calls:
            try:
                tc = json.loads(tc_json)
                result = _execute_tool(tc.get("name", ""), tc.get("arguments", {}))
            except Exception as exc:
                result = json.dumps({"error": f"Tool error: {exc}"})
            conversation.append({"role": "user", "content": f"<tool_result>{result}</tool_result>\n\nContinue your analysis. If you need more info, call another tool. Otherwise, provide your final assessment."})
    # Exhausted rounds — ask for summary
    conversation.append({"role": "user", "content": "You have reached the maximum number of tool calls. Please provide your final clinical assessment based on all the data gathered so far."})
    content = _llm_chat(conversation)
    if print_response:
        print(content)
    return content

print("Helper ready. Call ask_agent(\"your prompt\") to test the agent.")

# COMMAND ----------

# DBTITLE 1,Prompt 1 — Patient Discovery (single tool)
# MAGIC %md
# MAGIC ## Prompt 1 — Patient Discovery
# MAGIC **Tools exercised:** `list_all_patients`, `get_patient_overview`
# MAGIC
# MAGIC Asks the agent to list all patients, identify the one with the most encounters, and return their demographic overview. Tests basic tool selection and patient ID retrieval.

# COMMAND ----------

# DBTITLE 1,Prompt 1
response = ask_agent(PROMPTS[0]["prompt"])  # 1 — Patient Discovery

# COMMAND ----------

# DBTITLE 1,Prompt 2 — Multi-Tool Clinical Summary
# MAGIC %md
# MAGIC ## Prompt 2 — Multi-Tool Clinical Summary
# MAGIC **Tools exercised:** `list_all_patients`, `get_patient_overview`, `get_patient_encounters`, `get_patient_conditions`, `get_patient_medications`
# MAGIC
# MAGIC Asks the agent to find a male patient with many conditions, then pull encounters, conditions, and medications to build a clinical profile. Tests multi-round tool calling (3-4 tool rounds).

# COMMAND ----------

# DBTITLE 1,Prompt 2
response = ask_agent(PROMPTS[1]["prompt"])  # 2 — Multi-Tool Clinical Summary

# COMMAND ----------

# DBTITLE 1,Prompt 3 — Comprehensive Clinical Workup
# MAGIC %md
# MAGIC ## Prompt 3 — Comprehensive Clinical Workup
# MAGIC **Tools exercised:** All 7 patient tools (`get_patient_overview`, `get_patient_encounters`, `get_patient_conditions`, `get_patient_medications`, `get_patient_procedures`, `get_patient_vitals`, `get_clinical_context`)
# MAGIC
# MAGIC Asks the agent for a full clinical workup on a high-medication patient. Stresses the tool-calling loop to its max (MAX_TOOL_ROUNDS=8) and tests clinical reasoning over aggregated data.

# COMMAND ----------

# DBTITLE 1,Prompt 3
response = ask_agent(PROMPTS[2]["prompt"])  # 3 — Comprehensive Clinical Workup

# COMMAND ----------

# DBTITLE 1,Prompt 4 — Fitness-for-Duty Assessment
# MAGIC %md
# MAGIC ## Prompt 4 — Fitness-for-Duty Assessment
# MAGIC **Tools exercised:** `list_all_patients`, `get_patient_conditions`, `get_patient_medications`, `get_patient_vitals`, `get_patient_encounters`
# MAGIC
# MAGIC Aligns with the MedAgent thesis direction — asks the agent to assess fitness for a high-stakes evaluation based on chronic conditions, medications, and vitals. Tests clinical reasoning and risk flagging.

# COMMAND ----------

# DBTITLE 1,Prompt 4
response = ask_agent(PROMPTS[3]["prompt"])  # 4 — Fitness-for-Duty Assessment

# COMMAND ----------

# DBTITLE 1,Prompt 5 — Cardiovascular Deep Dive
# MAGIC %md
# MAGIC ## Prompt 5 — Cardiovascular Deep Dive
# MAGIC **Tools exercised:** `list_all_patients`, `get_patient_medications`, `get_patient_conditions`, `get_patient_vitals`
# MAGIC
# MAGIC Tests domain-specific reasoning — asks the agent to find a patient on cardiovascular medications and correlate their conditions and vital signs for a cardiovascular health assessment.

# COMMAND ----------

# DBTITLE 1,Prompt 5
response = ask_agent(PROMPTS[4]["prompt"])  # 5 — Cardiovascular Deep Dive

# COMMAND ----------

# DBTITLE 1,Suggested Quick Prompts
# MAGIC %md
# MAGIC ## Suggested Quick Prompts for the Chat Interface
# MAGIC
# MAGIC These short prompts are available as **clickable suggestion chips** in the ClinFit Agent chat UI (`chat.html`). They map to the detailed test prompts above:
# MAGIC
# MAGIC | Chat UI Suggestion | Maps to | Prompt # |
# MAGIC | --- | --- | --- |
# MAGIC | 📋 List all patients | Patient Discovery | Prompt 1 |
# MAGIC | 🩺 Full clinical workup | Comprehensive Clinical Workup | Prompt 3 |
# MAGIC | 👤 Clinical profile summary | Multi-Tool Clinical Summary | Prompt 2 |
# MAGIC | 💪 Fitness assessment | Fitness-for-Duty Assessment | Prompt 4 |
# MAGIC | ❤️ Cardiovascular review | Cardiovascular Deep Dive | Prompt 5 |
# MAGIC | ⚠️ Risk deterioration check | Multi-Tool Clinical Summary (variant) | Prompt 2 |
# MAGIC
# MAGIC ### Quick-test commands
# MAGIC
# MAGIC ```python
# MAGIC # Patient discovery
# MAGIC ask_agent("List all patients and their encounter counts")
# MAGIC
# MAGIC # Full clinical workup
# MAGIC ask_agent("Give me a full clinical workup for the patient with the most medications")
# MAGIC
# MAGIC # Clinical profile summary
# MAGIC ask_agent("Summarize the clinical profile of a male patient with many conditions")
# MAGIC
# MAGIC # Fitness assessment
# MAGIC ask_agent("Assess fitness for a patient with multiple chronic conditions")
# MAGIC
# MAGIC # Cardiovascular review
# MAGIC ask_agent("Review cardiovascular health for a patient on heart medications")
# MAGIC
# MAGIC # Risk deterioration check
# MAGIC ask_agent("Identify patients at risk of health deterioration")
# MAGIC ```