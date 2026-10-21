# Databricks notebook source
# DBTITLE 1,Load Config
# Analyze FHIR files in volume and extract to bronze tables using Auto Loader
import os
import json
from pyspark.sql import functions as F
from pyspark.sql.types import *

# ── Setup: install libs + load config ───────────────────────
# Notebook lives in <project>/notebooks/, so shared setup/config are one level up
%pip install -r ../setup/requirements.txt -q
import sys, importlib
sys.path.insert(0, "../setup")
if 'setup' in sys.modules:
    importlib.reload(sys.modules['setup'])
from setup import init
init()  # Injects volume_path, target_schema (schema-only), CATALOG, etc.
# Derive full namespace: target_schema is schema-only from init(); prepend CATALOG
target_schema = f"{CATALOG}.{target_schema}"  # e.g. healthcare.mimic_iv_bronze

# COMMAND ----------

print(f"volume_path: {volume_path}")
print(f"Target schema: {target_schema}")

# COMMAND ----------

# List all files in the volume
files = dbutils.fs.ls(volume_path)

print(f"Found {len(files)} files/folders in {volume_path}")
for file in files:
    print(f"  {file.path} - {file.name} - {file.size} bytes")

# COMMAND ----------

# Read compressed JSON files and load to bronze tables (using batch reads)
# Using mode("overwrite") so pipeline is idempotent -- re-running replaces all data
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {target_schema}")

for file_info in files:
    if file_info.name.endswith('.ndjson.gz'):
        # Extract resource type from filename (e.g., "MimicCondition.ndjson.gz" -> "MimicCondition")
        resource_type = file_info.name.replace('.ndjson.gz', '')
        table_name = f"{target_schema}.{resource_type.lower()}"
        
        print(f"\nProcessing {resource_type} -> {table_name} ...")
        
        # Read JSON with batch read (works on Spark Connect)
        df = spark.read \
            .option("multiLine", "true") \
            .option("compression", "gzip") \
            .json(file_info.path)
        
        # Write to bronze table (overwrite = idempotent, replaces existing data)
        df.write \
            .format("delta") \
            .mode("overwrite") \
            .option("mergeSchema", "true") \
            .saveAsTable(table_name)
        
        print(f"Loaded {resource_type} to {table_name} ({df.count()} rows)")

# COMMAND ----------

# Count of files processed and tables created from cell 4
print(f"Total files processed: {len([f for f in files if f.name.endswith('.ndjson.gz')])}")
print(f"Total tables created: {len([f for f in files if f.name.endswith('.ndjson.gz')])}")

# COMMAND ----------

# EDA for Bronze Tables
# Get list of all tables in the bronze schema
tables = spark.sql(f"SHOW TABLES IN {target_schema}").collect()

# Collect summary statistics for all tables
eda_summary = []

for table_info in tables:
    table_name = table_info.tableName
    full_table_name = f"{target_schema}.{table_name}"
    
    try:
        # Get row count
        df = spark.table(full_table_name)
        row_count = df.count()
        
        # Get schema info
        column_count = len(df.columns)
        
        # Get data types summary
        schema_info = df.dtypes
        schema_str = ", ".join([f"{col_name}: {col_type}" for col_name, col_type in schema_info[:5]])  # First 5 columns
        if len(schema_info) > 5:
            schema_str += f"... (+{len(schema_info) - 5} more)"
        
        # Get null counts if table has data
        null_summary = ""
        if row_count > 0:
            null_counts = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns]).collect()[0].asDict()
            cols_with_nulls = [(col, count) for col, count in null_counts.items() if count > 0]
            if cols_with_nulls:
                null_summary = "; ".join([f"{col}: {count} ({count/row_count*100:.1f}%)" for col, count in cols_with_nulls[:3]])
                if len(cols_with_nulls) > 3:
                    null_summary += f" (+{len(cols_with_nulls) - 3} more)"
            else:
                null_summary = "No nulls"
        else:
            null_summary = "Table empty"
        
        status = "✅ Success"
        
    except Exception as e:
        row_count = None
        column_count = None
        schema_str = "Error"
        null_summary = str(e)[:100]
        status = "❌ Error"
    
    eda_summary.append({
        "table_name": table_name,
        "row_count": row_count,
        "column_count": column_count,
        "schema_preview": schema_str,
        "null_summary": null_summary,
        "status": status
    })

# Create DataFrame from summary
eda_df = spark.createDataFrame(eda_summary)

# Add summary information as columns
eda_df_with_summary = eda_df.withColumn("schema", F.lit(target_schema)) \
                             .select("table_name", "row_count", "column_count", "schema_preview", "null_summary", "status")

display(eda_df_with_summary)