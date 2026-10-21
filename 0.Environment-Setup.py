# Databricks notebook source
# DBTITLE 1,Environment Setup
# MAGIC %md
# MAGIC # Environment Setup
# MAGIC
# MAGIC Run once per workspace: creates the Unity Catalog catalog, schemas, and UC volume from `config.yaml`, and seeds the volume with the MIMIC-IV demo FHIR files bundled in `dataset/fhir/`.
# MAGIC
# MAGIC **The dataset travels with the code** — no manual upload, so the project is fully portable across workspaces (e.g. Academy). After this notebook succeeds, run `1.End-to-End-Pipeline`.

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
DROP_EXISTING = False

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

# DBTITLE 1,Seed Volume from Dataset
# ── Seed UC volume from bundled dataset ─────────────────────
# The MIMIC-IV demo FHIR files ship with the code in `dataset/fhir/`, so a
# fresh workspace needs no manual upload — this cell copies any missing
# ndjson.gz files from the workspace folder into the UC volume.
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
else:
    print(f"Volume already up to date — all {len(src_files)} dataset files present.")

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

print("\nReady for pipeline run — open 1.End-to-End-Pipeline.")