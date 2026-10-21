# Databricks notebook source
# DBTITLE 1,EDA Title
# MAGIC %md
# MAGIC # Exploratory Data Analysis of MIMIC-IV (Bronze Layer)
# MAGIC
# MAGIC This notebook performs a comprehensive EDA on the MIMIC-IV clinical database demo dataset stored in FHIR format in the bronze schema. The analysis covers 30 tables spanning patient demographics, encounters, conditions, procedures, medications, observations, and specimens across general, ED, and ICU care settings. The insights here will inform the design of a healthcare agent.

# COMMAND ----------

# DBTITLE 1,Load Config
# ── Setup: install libs + load config ───────────────────────
# Notebook lives in <project>/notebooks/, so shared setup/config are one level up
%pip install -r ../setup/requirements.txt -q
import sys, importlib
sys.path.insert(0, "../setup")
if 'setup' in sys.modules:
    importlib.reload(sys.modules['setup'])
from setup import init
init()  # Injects catalog_schema, BRONZE, etc. into global scope

print(f"Bronze schema: {catalog_schema}")

# COMMAND ----------

# DBTITLE 1,Table Overview
from pyspark.sql import functions as F
import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns

sns.set_theme(style="whitegrid")
sns.set_palette("viridis")

# ============================================================
# Cell 1: Table Overview — Row Counts & Column Counts for All 30 Tables
# ============================================================

tables = spark.sql(f"SHOW TABLES IN {catalog_schema}").collect()
results = []
for t in tables:
    tbl = f"{catalog_schema}.{t.tableName}"
    try:
        cnt = spark.table(tbl).count()
        ncols = len(spark.table(tbl).columns)
        results.append((t.tableName, cnt, ncols))
    except Exception as e:
        results.append((t.tableName, -1, 0))

df_counts = pd.DataFrame(results, columns=["table_name", "row_count", "column_count"])
df_counts = df_counts.sort_values("row_count", ascending=False).reset_index(drop=True)
print(f"Total tables: {len(df_counts)}")
print(f"Total rows across all tables: {df_counts['row_count'].sum():,}")
display(df_counts)

# --- Visualizations ---
fig, axes = plt.subplots(2, 1, figsize=(14, 12))

top15 = df_counts.head(15)
sns.barplot(data=top15, x="row_count", y="table_name", ax=axes[0])
axes[0].set_title("Top 15 Tables by Row Count", fontsize=14, fontweight="bold")
axes[0].set_xlabel("Row Count (log scale)")
axes[0].set_ylabel("Table Name")
axes[0].set_xscale("log")

sns.barplot(data=df_counts.sort_values("column_count", ascending=False), x="column_count", y="table_name", ax=axes[1])
axes[1].set_title("All Tables by Column Count", fontsize=14, fontweight="bold")
axes[1].set_xlabel("Column Count")
axes[1].set_ylabel("Table Name")

plt.tight_layout()
plt.show()

# COMMAND ----------

# DBTITLE 1,Patient Demographics
# ============================================================
# Cell 2: Patient Demographics
# ============================================================

patient_df = spark.table(f"{catalog_schema}.MimicPatient")
print(f"Total patients: {patient_df.count()}")

# Gender distribution
gender_dist = patient_df.groupBy("gender").count().orderBy("count", ascending=False)
display(gender_dist)

# Visualize gender
gender_pd = gender_dist.toPandas()
fig, ax = plt.subplots(figsize=(6, 4))
sns.barplot(data=gender_pd, x="gender", y="count", ax=ax)
ax.set_title("Patient Gender Distribution", fontweight="bold")
plt.tight_layout()
plt.show()

# Marital status (nested in FHIR — only code, no text)
marital_df = patient_df.select(
    F.col("id"),
    F.col("gender"),
    F.col("birthDate"),
    F.col("maritalStatus.coding")[0].code.alias("marital_status"),
)
display(marital_df.limit(10))

# Marital status distribution
marital_dist = marital_df.groupBy("marital_status").count().orderBy("count", ascending=False)
display(marital_dist)

# Age distribution from birthDate
from pyspark.sql.functions import col, to_date, months_between, current_date, floor
age_df = patient_df.select(
    col("id"),
    col("gender"),
    to_date(col("birthDate")).alias("birth_date"),
)
age_df = age_df.withColumn("age_years", floor(months_between(current_date(), col("birth_date")) / 12))
print("\nAge summary:")
age_df.select("age_years").summary("min", "25%", "50%", "75%", "max").show()

# COMMAND ----------

# DBTITLE 1,Encounter Analysis
# ============================================================
# Cell 3: Encounter Analysis
# ============================================================

encounter_df = spark.table(f"{catalog_schema}.MimicEncounter")
enc_ed_df = spark.table(f"{catalog_schema}.MimicEncounterED")
enc_icu_df = spark.table(f"{catalog_schema}.MimicEncounterICU")

print(f"General encounters: {encounter_df.count()}")
print(f"ED encounters: {enc_ed_df.count()}")
print(f"ICU encounters: {enc_icu_df.count()}")

# Encounter class distribution
class_dist = encounter_df.select(
    F.col("class.code").alias("class_code"),
    F.col("class.display").alias("class_display"),
).groupBy("class_code", "class_display").count().orderBy("count", ascending=False)
print("\nEncounter class distribution:")
display(class_dist)

# Encounter status distribution
status_dist = encounter_df.groupBy("status").count().orderBy("count", ascending=False)
print("\nEncounter status distribution:")
display(status_dist)

# Service type distribution (serviceType.coding only has code, no display)
service_dist = encounter_df.select(
    F.col("serviceType.coding")[0].code.alias("service_code"),
).groupBy("service_code").count().orderBy("count", ascending=False)
print("\nService type distribution:")
display(service_dist)

# Encounter type distribution (type has display)
type_dist = encounter_df.select(
    F.explode("type").alias("type_arr"),
    F.col("type_arr.coding")[0].code.alias("type_code"),
    F.col("type_arr.coding")[0].display.alias("type_display"),
).groupBy("type_code", "type_display").count().orderBy("count", ascending=False)
print("\nEncounter type distribution:")
display(type_dist)

# Visualize encounter class
class_pd = class_dist.toPandas()
fig, ax = plt.subplots(figsize=(10, 5))
sns.barplot(data=class_pd, x="count", y="class_display", ax=ax)
ax.set_title("Encounter Class Distribution", fontweight="bold")
plt.tight_layout()
plt.show()

# COMMAND ----------

# DBTITLE 1,Condition Analysis
# ============================================================
# Cell 4: Condition Analysis
# ============================================================

condition_df = spark.table(f"{catalog_schema}.MimicCondition")
condition_ed_df = spark.table(f"{catalog_schema}.MimicConditionED")

print(f"General conditions: {condition_df.count()}")
print(f"ED conditions: {condition_ed_df.count()}")

# Top condition codes
top_conditions = condition_df.select(
    F.explode("code.coding").alias("coding"),
).select(
    F.col("coding.code").alias("code"),
    F.col("coding.display").alias("display"),
).groupBy("code", "display").count().orderBy("count", ascending=False).limit(20)

print("\nTop 20 conditions:")
display(top_conditions)

# Visualize top 10 conditions
cond_pd = top_conditions.limit(10).toPandas()
fig, ax = plt.subplots(figsize=(12, 6))
sns.barplot(data=cond_pd, x="count", y="display", ax=ax)
ax.set_title("Top 10 Conditions", fontweight="bold")
plt.tight_layout()
plt.show()

# Category distribution
cat_dist = condition_df.select(
    F.explode("category").alias("cat"),
).select(
    F.col("cat.coding")[0].code.alias("category_code"),
).groupBy("category_code").count().orderBy("count", ascending=False)
print("\nCondition category distribution:")
display(cat_dist)

# COMMAND ----------

# DBTITLE 1,Procedure Analysis
# ============================================================
# Cell 5: Procedure Analysis
# ============================================================

procedure_df = spark.table(f"{catalog_schema}.MimicProcedure")
procedure_ed_df = spark.table(f"{catalog_schema}.MimicProcedureED")
procedure_icu_df = spark.table(f"{catalog_schema}.MimicProcedureICU")

print(f"General procedures: {procedure_df.count()}")
print(f"ED procedures: {procedure_ed_df.count()}")
print(f"ICU procedures: {procedure_icu_df.count()}")

# Top procedure codes
top_procedures = procedure_df.select(
    F.explode("code.coding").alias("coding"),
).select(
    F.col("coding.code").alias("code"),
    F.col("coding.display").alias("display"),
).groupBy("code", "display").count().orderBy("count", ascending=False).limit(20)

print("\nTop 20 procedures:")
display(top_procedures)

# Visualize top 10 procedures
proc_pd = top_procedures.limit(10).toPandas()
fig, ax = plt.subplots(figsize=(12, 6))
sns.barplot(data=proc_pd, x="count", y="display", ax=ax)
ax.set_title("Top 10 Procedures", fontweight="bold")
plt.tight_layout()
plt.show()

# Procedure status distribution
status_dist = procedure_df.groupBy("status").count().orderBy("count", ascending=False)
print("\nProcedure status distribution:")
display(status_dist)

# COMMAND ----------

# DBTITLE 1,Medication Analysis
# ============================================================
# Cell 6: Medication Analysis
# ============================================================

med_df = spark.table(f"{catalog_schema}.MimicMedication")
med_admin_df = spark.table(f"{catalog_schema}.MimicMedicationAdministration")
med_admin_icu_df = spark.table(f"{catalog_schema}.MimicMedicationAdministrationICU")
med_req_df = spark.table(f"{catalog_schema}.MimicMedicationRequest")
med_disp_df = spark.table(f"{catalog_schema}.MimicMedicationDispense")

print(f"Medications: {med_df.count()}")
print(f"Medication Administrations: {med_admin_df.count()}")
print(f"ICU Medication Administrations: {med_admin_icu_df.count()}")
print(f"Medication Requests: {med_req_df.count()}")
print(f"Medication Dispenses: {med_disp_df.count()}")

# Top medications with names (from identifier where system = mimic-medication-name)
top_meds = med_df.select(
    F.explode("code.coding").alias("coding"),
    F.explode("identifier").alias("ident"),
).filter(
    F.col("ident.system").contains("mimic-medication-name")
).select(
    F.col("coding.code").alias("ndc_code"),
    F.col("ident.value").alias("medication_name"),
).groupBy("ndc_code", "medication_name").count().orderBy("count", ascending=False).limit(20)

print("\nTop 20 medications:")
display(top_meds)

# Visualize top 10 medications by name
med_pd = top_meds.limit(10).toPandas()
fig, ax = plt.subplots(figsize=(12, 6))
sns.barplot(data=med_pd, x="count", y="medication_name", ax=ax)
ax.set_title("Top 10 Medications", fontweight="bold")
ax.set_xlabel("Count")
ax.set_ylabel("Medication")
plt.tight_layout()
plt.show()

# Medication status distribution
status_dist = med_df.groupBy("status").count().orderBy("count", ascending=False)
print("\nMedication status distribution:")
display(status_dist)

# COMMAND ----------

# DBTITLE 1,Observation Analysis
# ============================================================
# Cell 7: Observation Analysis
# ============================================================

obs_lab_df = spark.table(f"{catalog_schema}.MimicObservationLabevents")
obs_chart_df = spark.table(f"{catalog_schema}.MimicObservationChartevents")
obs_ed_df = spark.table(f"{catalog_schema}.MimicObservationED")
obs_vitals_df = spark.table(f"{catalog_schema}.MimicObservationVitalSignsED")
obs_output_df = spark.table(f"{catalog_schema}.MimicObservationOutputevents")
obs_dt_df = spark.table(f"{catalog_schema}.MimicObservationDatetimeevents")

print(f"Lab observations: {obs_lab_df.count()}")
print(f"Chart events: {obs_chart_df.count()}")
print(f"ED observations: {obs_ed_df.count()}")
print(f"ED vital signs: {obs_vitals_df.count()}")
print(f"Output events: {obs_output_df.count()}")
print(f"Datetime events: {obs_dt_df.count()}")

# Observation status distribution across all observation tables
obs_tables = {
    "Lab": obs_lab_df,
    "Chart": obs_chart_df,
    "ED": obs_ed_df,
    "Vitals": obs_vitals_df,
    "Output": obs_output_df,
    "Datetime": obs_dt_df,
}

all_status = []
for name, df in obs_tables.items():
    if "status" in df.columns:
        status_counts = df.groupBy("status").count().withColumn("source", F.lit(name))
        all_status.append(status_counts)

if all_status:
    from functools import reduce
    status_combined = reduce(lambda a, b: a.unionByName(b), all_status)
    print("\nObservation status by source:")
    display(status_combined.orderBy("source", "count", ascending=False))

# Top lab observation codes
top_lab_obs = obs_lab_df.select(
    F.explode("code.coding").alias("coding"),
).select(
    F.col("coding.code").alias("code"),
    F.col("coding.display").alias("display"),
).groupBy("code", "display").count().orderBy("count", ascending=False).limit(15)

print("\nTop 15 lab observations:")
display(top_lab_obs)

# COMMAND ----------

# DBTITLE 1,Missing Values Analysis
# ============================================================
# Cell 8: Missing Values Analysis
# ============================================================

key_tables = [
    "MimicPatient", "MimicEncounter", "MimicCondition", "MimicProcedure",
    "MimicMedication", "MimicMedicationAdministration", "MimicMedicationRequest",
    "MimicObservationLabevents", "MimicObservationChartevents",
    "MimicSpecimen", "MimicSpecimenLab",
]

missing_results = []
for table_name in key_tables:
    try:
        df = spark.table(f"{catalog_schema}.{table_name}")
        total = df.count()
        for col_name in df.columns:
            null_count = df.filter(F.col(col_name).isNull()).count()
            if null_count > 0:
                pct = (null_count / total * 100) if total > 0 else 0
                missing_results.append((table_name, col_name, null_count, pct))
    except Exception:
        pass

missing_df = pd.DataFrame(missing_results, columns=["table", "column", "null_count", "null_pct"])
missing_df = missing_df.sort_values("null_pct", ascending=False).reset_index(drop=True)

print(f"Columns with missing values: {len(missing_df)}")
display(missing_df.head(30))

# Visualize top missing columns
if len(missing_df) > 0:
    top_missing = missing_df.head(15)
    fig, ax = plt.subplots(figsize=(12, 6))
    sns.barplot(data=top_missing, x="null_pct", y="column", hue="table", ax=ax)
    ax.set_title("Top 15 Columns by Missing %", fontweight="bold")
    ax.set_xlabel("Missing %")
    plt.tight_layout()
    plt.show()

# COMMAND ----------

# DBTITLE 1,Patient Activity Summary
# ============================================================
# Cell 9: Patient Activity Summary
# ============================================================

# Encounters per patient
enc_per_patient = spark.table(f"{catalog_schema}.MimicEncounter").select(
    F.col("subject.reference").alias("patient_ref"),
    F.col("id").alias("encounter_id"),
).groupBy("patient_ref").count().withColumnRenamed("count", "encounter_count")

print("Encounters per patient summary:")
enc_per_patient.select("encounter_count").summary("min", "25%", "50%", "75%", "max").show()

# Distribution
enc_pp_pd = enc_per_patient.toPandas()
fig, ax = plt.subplots(figsize=(10, 5))
sns.histplot(data=enc_pp_pd, x="encounter_count", bins=20, ax=ax)
ax.set_title("Encounters per Patient Distribution", fontweight="bold")
plt.tight_layout()
plt.show()

# Conditions per patient
cond_per_patient = spark.table(f"{catalog_schema}.MimicCondition").select(
    F.col("subject.reference").alias("patient_ref"),
).groupBy("patient_ref").count().withColumnRenamed("count", "condition_count")

print("\nConditions per patient summary:")
cond_per_patient.select("condition_count").summary("min", "25%", "50%", "75%", "max").show()

# Procedures per patient
proc_per_patient = spark.table(f"{catalog_schema}.MimicProcedure").select(
    F.col("subject.reference").alias("patient_ref"),
).groupBy("patient_ref").count().withColumnRenamed("count", "procedure_count")

print("\nProcedures per patient summary:")
proc_per_patient.select("procedure_count").summary("min", "25%", "50%", "75%", "max").show()

# Combined activity summary
print("\nCombined patient activity summary:")
activity = enc_per_patient.join(cond_per_patient, "patient_ref", "outer").join(proc_per_patient, "patient_ref", "outer")
activity = activity.fillna(0, subset=["encounter_count", "condition_count", "procedure_count"])
display(activity.orderBy(F.col("encounter_count").desc()).limit(20))

# COMMAND ----------

# DBTITLE 1,Cross-Table Summary
# ============================================================
# Cell 10: Cross-Table Summary & Key Insights
# ============================================================

summary_data = []
for table_name in [t.tableName for t in spark.sql(f"SHOW TABLES IN {catalog_schema}").collect()]:
    try:
        df = spark.table(f"{catalog_schema}.{table_name}")
        cnt = df.count()
        ncols = len(df.columns)
        summary_data.append((table_name, cnt, ncols))
    except:
        summary_data.append((table_name, -1, 0))

summary_df = pd.DataFrame(summary_data, columns=["table", "rows", "columns"])
summary_df = summary_df.sort_values("rows", ascending=False).reset_index(drop=True)

print("=" * 60)
print("MIMIC-IV BRONZE LAYER SUMMARY")
print("=" * 60)
print(f"Total tables: {len(summary_df)}")
print(f"Total rows: {summary_df['rows'].sum():,}")
print(f"Total columns: {summary_df['columns'].sum():,}")
print(f"\nLargest table: {summary_df.iloc[0]['table']} ({summary_df.iloc[0]['rows']:,} rows)")
print(f"Smallest table: {summary_df.iloc[-1]['table']} ({summary_df.iloc[-1]['rows']:,} rows)")
print("\nFull table inventory:")
display(summary_df)

# Category breakdown (table names from SHOW TABLES are lowercase)
_summary_lower = summary_df["table"].str.lower()
categories = {
    "Patient": _summary_lower == "mimicpatient",
    "Encounter": _summary_lower.isin(["mimicencounter", "mimicencountered", "mimicencountericu"]),
    "Condition": _summary_lower.isin(["mimiccondition", "mimicconditioned"]),
    "Procedure": _summary_lower.isin(["mimicprocedure", "mimicprocedureed", "mimicprocedureicu"]),
    "Medication": _summary_lower.str.contains("medication"),
    "Observation": _summary_lower.str.contains("observation"),
    "Specimen": _summary_lower.str.contains("specimen"),
}
_all_named = pd.Series(False, index=summary_df.index)
for mask in categories.values():
    _all_named = _all_named | mask
categories["Other"] = ~_all_named

cat_summary = []
for cat, mask in categories.items():
    cat_tables = summary_df[mask]
    cat_summary.append((cat, len(cat_tables), cat_tables["rows"].sum()))

cat_df = pd.DataFrame(cat_summary, columns=["category", "table_count", "total_rows"])
print("\nRows by data category:")
display(cat_df)

fig, ax = plt.subplots(figsize=(10, 6))
sns.barplot(data=cat_df, x="total_rows", y="category", ax=ax)
ax.set_title("Rows by Data Category", fontweight="bold")
ax.set_xlabel("Total Rows")
plt.tight_layout()
plt.show()

print("\n*** EDA Complete ***")