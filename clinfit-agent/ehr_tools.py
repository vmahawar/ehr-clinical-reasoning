"""
ehr-multi-agent - Clinical Context Tools (Gold Layer)
====================================================
Function tools that call Unity Catalog SQL functions in the
tools schema (healthcare.clinfit_agent_tools). These functions
query the pre-aggregated gold tables, which are already
flattened and cleaned - much simpler and more reliable than
querying raw FHIR bronze tables.
"""

import json
import os
from databricks.sdk import WorkspaceClient

# --- Databricks client -------------------------------------------------
ws = WorkspaceClient()

# valueFrom: gold-table-patient-overview resolves to the full table name
# (catalog.schema.table); strip the table name to get the schema namespace.
_gold_ref = os.getenv("GOLD_TABLE_REF", "healthcare.clinfit_agent_gold.patient_overview")
GOLD_SCHEMA = _gold_ref.rsplit(".", 1)[0] if _gold_ref.count(".") >= 2 else _gold_ref

# valueFrom: gold-function-clinical-ctx resolves to the full UC function name
# (catalog.schema.function); strip the function name to get the tools
# schema where the 7 agent tool functions live (see tools/gold_functions.sql).
_tools_ref = os.getenv("TOOLS_FUNCTION_REF", "healthcare.clinfit_agent_tools.get_clinical_context")
TOOLS_SCHEMA = _tools_ref.rsplit(".", 1)[0] if _tools_ref.count(".") >= 2 else _tools_ref

# --- Warehouse resolution ----------------------------------------------
_warehouse_id: str | None = None


def _get_warehouse_id() -> str | None:
    """Resolve a SQL warehouse ID from env var or auto-detect.
    If the resolved warehouse is STOPPED, start it and wait for RUNNING."""
    global _warehouse_id
    if _warehouse_id:
        return _warehouse_id

    _warehouse_id = os.getenv("WAREHOUSE_ID")
    if not _warehouse_id:
        # Auto-detect first available warehouse (any state)
        try:
            for wh in ws.warehouses.list():
                _warehouse_id = wh.id
                break
        except Exception:
            pass

    if not _warehouse_id:
        return None

    # Ensure the warehouse is running (auto-start if stopped)
    try:
        wh = ws.warehouses.get(_warehouse_id)
        if wh.state == "STOPPED":
            print(f"[ehr_tools] Warehouse {_warehouse_id} is STOPPED — starting...")
            ws.warehouses.start(_warehouse_id)
            # Wait for RUNNING (max ~60s)
            import time as _t
            for _ in range(30):
                _t.sleep(2)
                wh = ws.warehouses.get(_warehouse_id)
                if wh.state == "RUNNING":
                    print(f"[ehr_tools] Warehouse is now RUNNING.")
                    break
                if wh.state not in ("STARTING", "RUNNING"):
                    print(f"[ehr_tools] Warehouse state: {wh.state} — aborting.")
                    return None
        elif wh.state == "STARTING":
            import time as _t
            for _ in range(30):
                _t.sleep(2)
                wh = ws.warehouses.get(_warehouse_id)
                if wh.state == "RUNNING":
                    break
                if wh.state not in ("STARTING", "RUNNING"):
                    return None
    except Exception:
        pass

    return _warehouse_id


# --- SQL helper ---------------------------------------------------------
def _run_sql(sql: str, max_rows: int = 200) -> str:
    """Execute a SQL statement and return rows as a JSON string."""
    wh_id = _get_warehouse_id()
    if not wh_id:
        return json.dumps({
            "error": "No SQL warehouse available. Set WAREHOUSE_ID env var."
        })

    try:
        resp = ws.statement_execution.execute_statement(
            statement=sql,
            warehouse_id=wh_id,
            wait_timeout="50s",
            byte_limit=5000000,
        )
    except Exception as exc:
        return json.dumps({"error": f"SQL execution failed: {exc}"})

    status = getattr(resp, "status", None)
    state = getattr(status, "state", None) if status else None
    state_val = getattr(state, "value", state)  # handle enum or string
    if state_val != "SUCCEEDED":
        return json.dumps({"error": f"Statement status: {state}"})

    # Extract columns
    columns: list[str] = []
    manifest = getattr(resp, "manifest", None)
    if manifest and getattr(manifest, "schema", None):
        columns = [
            col.name for col in manifest.schema.columns
        ]

    # Extract rows
    rows: list[dict] = []
    result = getattr(resp, "result", None)
    if result and getattr(result, "data_array", None):
        for row in result.data_array[:max_rows]:
            row_dict = {}
            for i, col in enumerate(columns):
                val = row[i] if i < len(row) else None
                row_dict[col] = val if val else None
            rows.append(row_dict)

    return json.dumps(rows, indent=2, default=str)


# --- UC Function helper ------------------------------------------------
def _run_function(func_name: str, patient_id: str) -> str:
    """Call a UC SQL function and return the JSON result string."""
    wh_id = _get_warehouse_id()
    if not wh_id:
        return json.dumps({
            "error": "No SQL warehouse available. Set WAREHOUSE_ID env var."
        })

    sql = f"SELECT {TOOLS_SCHEMA}.{func_name}('{patient_id}') AS result"

    try:
        resp = ws.statement_execution.execute_statement(
            statement=sql,
            warehouse_id=wh_id,
            wait_timeout="50s",
            byte_limit=5000000,
        )
    except Exception as exc:
        return json.dumps({"error": f"SQL execution failed: {exc}"})

    status = getattr(resp, "status", None)
    state = getattr(status, "state", None) if status else None
    state_val = getattr(state, "value", state)  # handle enum or string
    if state_val != "SUCCEEDED":
        return json.dumps({"error": f"Statement status: {state}"})

    result = getattr(resp, "result", None)
    if result and getattr(result, "data_array", None):
        row = result.data_array[0]
        return row[0] if row and row[0] else json.dumps([])

    return json.dumps([])


# =====================================================================
#  Function Tools (callable by the LLM agent)
# =====================================================================

def list_all_patients() -> str:
    """List all patients with demographics and encounter/condition/medication/procedure counts.
    Useful for finding a patient to analyze."""
    return _run_sql(f"""
        SELECT patient_id, gender, birth_date, mimic_id,
               encounter_count, condition_count, medication_count, procedure_count
        FROM {GOLD_SCHEMA}.patient_overview
        ORDER BY encounter_count DESC
    """, max_rows=100)


def get_patient_overview(patient_id: str) -> str:
    """Retrieve demographics and summary counts for a specific patient.
    Returns gender, birth date, marital status, race, and encounter/condition/
    medication/procedure counts.
    Pass the patient UUID (e.g. 'cb70e6ae-90b1-562b-8ab0-467c65d18d5e')."""
    return _run_function("get_patient_overview", patient_id)


def get_patient_demographics(patient_id: str) -> str:
    """Alias for get_patient_overview. Retrieve demographics for a patient.
    Pass the patient UUID."""
    return get_patient_overview(patient_id)


def get_patient_encounters(patient_id: str) -> str:
    """Retrieve encounter summary for a patient by care setting (General, ED, ICU).
    Returns encounter class, counts, and date ranges. Pass the patient UUID."""
    return _run_function("get_patient_encounters", patient_id)


def get_patient_conditions(patient_id: str) -> str:
    """Retrieve all diagnoses/conditions for a patient. Returns ICD-10 codes,
    diagnosis descriptions, care setting, and occurrence counts.
    Pass the patient UUID."""
    return _run_function("get_patient_conditions", patient_id)


def get_patient_medications(patient_id: str) -> str:
    """Retrieve medication history for a patient. Returns medication names,
    codes, care setting, and dispense counts. Pass the patient UUID."""
    return _run_function("get_patient_medications", patient_id)


def get_patient_procedures(patient_id: str) -> str:
    """Retrieve all procedures for a patient across general, ED, and ICU settings.
    Returns procedure codes, names, and counts. Pass the patient UUID."""
    return _run_function("get_patient_procedures", patient_id)


def get_patient_vital_signs(patient_id: str) -> str:
    """Alias for get_patient_vitals. Retrieve vital signs summary."""
    return get_patient_vitals(patient_id)


def get_patient_vitals(patient_id: str) -> str:
    """Retrieve vital signs summary for a patient. Returns vital type, unit,
    observation count, average/min/max values, and last recorded time.
    Pass the patient UUID."""
    return _run_function("get_patient_vitals", patient_id)


def get_clinical_context(patient_id: str) -> str:
    """Retrieve comprehensive clinical context for a patient.
    Returns total encounters, distinct diagnoses, medications, and procedures.
    Pass the patient UUID."""
    return _run_function("get_clinical_context", patient_id)


def build_clinical_context(patient_id: str) -> str:
    """Build full structured clinical context combining all gold layer data.
    Pass the patient UUID."""
    sections = {}
    sections["overview"] = json.loads(get_patient_overview(patient_id))
    sections["encounters"] = json.loads(get_patient_encounters(patient_id))
    sections["conditions"] = json.loads(get_patient_conditions(patient_id))
    sections["medications"] = json.loads(get_patient_medications(patient_id))
    sections["procedures"] = json.loads(get_patient_procedures(patient_id))
    sections["vitals"] = json.loads(get_patient_vitals(patient_id))
    sections["clinical_context"] = json.loads(get_clinical_context(patient_id))
    return json.dumps(sections, indent=2, default=str)


# =====================================================================
#  Tool Registry -- metadata for manual tool-calling loop
# =====================================================================
TOOL_REGISTRY = {
    "list_all_patients": {
        "func": list_all_patients,
        "description": "List all 100 patients with demographics and encounter/condition/medication/procedure counts.",
        "params": {},
    },
    "get_patient_overview": {
        "func": get_patient_overview,
        "description": "Retrieve demographics and summary counts for a specific patient.",
        "params": {"patient_id": "string (patient UUID)"},
    },
    "get_patient_demographics": {
        "func": get_patient_demographics,
        "description": "Alias for get_patient_overview.",
        "params": {"patient_id": "string (patient UUID)"},
    },
    "get_patient_encounters": {
        "func": get_patient_encounters,
        "description": "Retrieve encounter summary for a patient by care setting (General, ED, ICU).",
        "params": {"patient_id": "string (patient UUID)"},
    },
    "get_patient_conditions": {
        "func": get_patient_conditions,
        "description": "Retrieve all diagnoses/conditions for a patient.",
        "params": {"patient_id": "string (patient UUID)"},
    },
    "get_patient_medications": {
        "func": get_patient_medications,
        "description": "Retrieve medication history for a patient.",
        "params": {"patient_id": "string (patient UUID)"},
    },
    "get_patient_procedures": {
        "func": get_patient_procedures,
        "description": "Retrieve all procedures for a patient across all care settings.",
        "params": {"patient_id": "string (patient UUID)"},
    },
    "get_patient_vitals": {
        "func": get_patient_vitals,
        "description": "Retrieve vital signs summary for a patient.",
        "params": {"patient_id": "string (patient UUID)"},
    },
    "get_patient_vital_signs": {
        "func": get_patient_vital_signs,
        "description": "Alias for get_patient_vitals.",
        "params": {"patient_id": "string (patient UUID)"},
    },
    "get_clinical_context": {
        "func": get_clinical_context,
        "description": "Retrieve comprehensive clinical context with total encounters, distinct diagnoses, medications, and procedures.",
        "params": {"patient_id": "string (patient UUID)"},
    },
    "build_clinical_context": {
        "func": build_clinical_context,
        "description": "Build full structured clinical context combining all gold layer data for a patient.",
        "params": {"patient_id": "string (patient UUID)"},
    },
}