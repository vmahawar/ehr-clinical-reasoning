"""Setup module for MIMIC-IV Medallion Pipeline notebooks.

Reads config.yaml, creates widgets, and injects all variables into the
calling notebook's global scope via inspect.

Usage in notebooks:
    %pip install -r setup/requirements.txt -q
    import sys
    sys.path.insert(0, "setup")
    from setup import init
    init()  # VOLUME_PATH, BRONZE, SILVER, GOLD, etc. now available
"""
import os
import yaml
import inspect

# ── Project paths (resolved from this file, not the caller's cwd) ──
# Layout:  <project>/setup/setup.py, <project>/config/config.yaml,
#          <project>/notebooks/<2..8 notebooks>, <project>/1.Environment-Setup
# so notebooks work from any sub-folder of the project.
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NOTEBOOKS_PATH = os.path.join(PROJECT_ROOT, "notebooks")

# ── Config path resolution ─────────────────────────────────
_CONFIG_CANDIDATES = [
    os.path.join(PROJECT_ROOT, "config", "config.yaml"),
    os.path.join(os.getcwd(), "config", "config.yaml"),
]

_config = None


def _find_config_path() -> str:
    for path in _CONFIG_CANDIDATES:
        if os.path.exists(path):
            return path
    raise FileNotFoundError(f"config.yaml not found in: {_CONFIG_CANDIDATES}")


def _load_config() -> dict:
    """Load and cache config.yaml."""
    global _config
    if _config is None:
        with open(_find_config_path()) as f:
            _config = yaml.safe_load(f)
    return _config


def get_schema(layer: str) -> str:
    """Get fully qualified schema name (catalog.schema)."""
    cfg = _load_config()
    return f"{cfg['catalog']}.{cfg['schemas'][layer]}"


def init():
    """Initialize notebook config from config.yaml.

    Creates ALL widgets with defaults from config.yaml. Pipeline runner
    widget overrides are preserved automatically.

    ALL variables are injected into the calling notebook's global scope
    via inspect — no dict extraction needed.

    Usage:
        from setup import init
        init()  # VOLUME_PATH, BRONZE, SILVER, GOLD, etc. now available
    """
    cfg = _load_config()
    pipe = cfg.get("pipeline", {})
    catalog = cfg["catalog"]
    schemas = cfg["schemas"]

    # Get dbutils from caller's global scope (always available in notebooks)
    caller_frame = inspect.currentframe().f_back
    dbutils = caller_frame.f_globals.get("dbutils")
    if dbutils is None:
        from databricks.sdk.runtime import dbutils

    # Derive volume_path from catalog + raw schema if not in config
    volume_path = cfg.get("volume_path") or f"/Volumes/{catalog}/{schemas['raw']}/fhir/"

    # Bundled dataset folder (travels with the code; seeded into the volume).
    # Resolved relative to the project root (parent of this setup/ folder)
    # so it works regardless of the notebook's working directory.
    project_root = PROJECT_ROOT
    ds_rel = cfg.get("dataset_path", "dataset/fhir")
    dataset_path = ds_rel if os.path.isabs(ds_rel) else os.path.join(project_root, ds_rel)

    # Create ALL widgets (overrides from pipeline runner are preserved)
    dbutils.widgets.text("volume_path", volume_path)
    # Schema widgets store schema names only (no catalog prefix) —
    # full namespace is derived as f"{CATALOG}.{schema}" where needed.
    dbutils.widgets.text("target_schema", schemas['bronze'])
    dbutils.widgets.text("bronze_schema", schemas['bronze'])
    dbutils.widgets.text("silver_schema", schemas['silver'])
    dbutils.widgets.text("gold_schema", schemas['gold'])

    # Auto-detect warehouse ID if not in config
    warehouse_id = cfg.get("warehouse_id")
    if not warehouse_id:
        try:
            from databricks.sdk import WorkspaceClient
            _ws = WorkspaceClient()
            _wh = list(_ws.warehouses.list())
            warehouse_id = _wh[0].id if _wh else None
        except Exception:
            warehouse_id = None

    # Strip catalog prefix from widget values for backward compatibility
    # (old widgets may contain "catalog.schema"; new ones store "schema" only)
    def _schema_only(val):
        return val.split(".", 1)[1] if val and val.startswith(f"{catalog}.") else val

    _bronze = _schema_only(dbutils.widgets.get("bronze_schema"))
    _silver = _schema_only(dbutils.widgets.get("silver_schema"))
    _gold = _schema_only(dbutils.widgets.get("gold_schema"))
    _target = _schema_only(dbutils.widgets.get("target_schema"))

    # Build all variables (all naming variations used across notebooks)
    variables = {
        "cfg": cfg,
        "DATASET_PATH": dataset_path,
        "dataset_path": dataset_path,
        "CATALOG": catalog,
        "VOLUME_PATH": dbutils.widgets.get("volume_path") or volume_path,
        "volume_path": dbutils.widgets.get("volume_path") or volume_path,
        "TARGET_SCHEMA": _target,
        "target_schema": _target,
        # Schema-only variables (widget values = config schema names)
        "BRONZE_SCHEMA": _bronze,
        "SILVER_SCHEMA": _silver,
        "GOLD_SCHEMA": _gold,
        # Full-namespace variables (catalog.schema) — use these in SQL
        "BRONZE": f"{catalog}.{_bronze}",
        "SILVER": f"{catalog}.{_silver}",
        "GOLD": f"{catalog}.{_gold}",
        "catalog_schema": f"{catalog}.{_target}",
        # Project root (config/, setup/, clinfit-agent/, experiment/ live here)
        "PROJECT_ROOT": PROJECT_ROOT,
        "BASE_PATH": pipe.get("base_path", PROJECT_ROOT),
        "base_path": pipe.get("base_path", PROJECT_ROOT),
        # Folder holding the pipeline notebooks (2..8) used as job tasks
        "NOTEBOOKS_PATH": pipe.get("notebooks_path", NOTEBOOKS_PATH),
        "CONFIG_PATH": _find_config_path(),
        "JOB_NAME": pipe.get("job_name", "MIMIC-IV Medallion Pipeline"),
        "job_name": pipe.get("job_name", "MIMIC-IV Medallion Pipeline"),
        "SKIP_EDA": pipe.get("skip_eda", False),
        "skip_eda": pipe.get("skip_eda", False),
        "TIMEOUT": pipe.get("timeout_seconds", 1200),
        "timeout": pipe.get("timeout_seconds", 1200),
        "WAREHOUSE_ID": warehouse_id,
        "warehouse_id": warehouse_id,
    }

    # Inject ALL variables into caller's global scope
    caller_frame = inspect.currentframe().f_back
    caller_frame.f_globals.update(variables)

    return variables
