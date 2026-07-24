from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(
    name="healthcare.bronze.bronze_medications",
    comment="Raw medication prescription and administration records",
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.zOrderCols": "patient_id,start_date"
    }
)
def bronze_medications():
    return (
        spark.readStream
            .format("rate")
            .option("rowsPerSecond", 3)
            .option("numPartitions", 2)
            .load()
            .withColumn("medication_id", F.concat(F.lit("MED-"), F.col("value").cast("string")))
            .withColumn("patient_id", F.concat(F.lit("PAT-"), (F.rand() * 100).cast("int").cast("string")))
            .withColumn("encounter_id", F.concat(F.lit("ENC-"), (F.rand() * 200).cast("int").cast("string")))
            .withColumn("med_type",
                F.when(F.rand() < 0.15, F.lit("lisinopril"))
                 .when(F.rand() < 0.30, F.lit("metformin"))
                 .when(F.rand() < 0.45, F.lit("atorvastatin"))
                 .when(F.rand() < 0.60, F.lit("amlodipine"))
                 .when(F.rand() < 0.75, F.lit("levothyroxine"))
                 .when(F.rand() < 0.85, F.lit("albuterol"))
                 .otherwise(F.lit("ibuprofen")))
            .withColumn("medication_code",
                F.when(F.col("med_type") == "lisinopril", F.lit("314076"))
                 .when(F.col("med_type") == "metformin", F.lit("860975"))
                 .when(F.col("med_type") == "atorvastatin", F.lit("617310"))
                 .when(F.col("med_type") == "amlodipine", F.lit("197361"))
                 .when(F.col("med_type") == "levothyroxine", F.lit("966221"))
                 .when(F.col("med_type") == "albuterol", F.lit("745678"))
                 .otherwise(F.lit("5640")))
            .withColumn("medication_name",
                F.when(F.col("med_type") == "lisinopril", F.lit("Lisinopril 10 MG Oral Tablet"))
                 .when(F.col("med_type") == "metformin", F.lit("Metformin hydrochloride 500 MG Oral Tablet"))
                 .when(F.col("med_type") == "atorvastatin", F.lit("Atorvastatin 20 MG Oral Tablet"))
                 .when(F.col("med_type") == "amlodipine", F.lit("Amlodipine 5 MG Oral Tablet"))
                 .when(F.col("med_type") == "levothyroxine", F.lit("Levothyroxine Sodium 0.05 MG Oral Tablet"))
                 .when(F.col("med_type") == "albuterol", F.lit("Albuterol 0.09 MG/ACTUAT Metered Dose Inhaler"))
                 .otherwise(F.lit("Ibuprofen 200 MG Oral Tablet")))
            .withColumn("dosage",
                F.when(F.col("med_type") == "albuterol", F.lit("2 puffs every 4-6 hours as needed"))
                 .when(F.col("med_type") == "ibuprofen", F.lit("200-400mg every 4-6 hours as needed"))
                 .otherwise(F.lit("1 tablet once daily")))
            .withColumn("route",
                F.when(F.col("med_type") == "albuterol", F.lit("inhalation"))
                 .otherwise(F.lit("oral")))
            .withColumn("start_date",
                F.date_sub(F.current_date(), (F.rand() * 180).cast("int")))
            .withColumn("end_date",
                F.when(F.col("med_type").isin(["ibuprofen", "albuterol"]),
                    F.date_add(F.col("start_date"), (30 + F.rand() * 60).cast("int")))
                 .otherwise(F.lit(None)))
            .withColumn("prescriber_id", F.concat(F.lit("PROV-"), (F.rand() * 50).cast("int").cast("string")))
            .withColumn("pharmacy_id", F.concat(F.lit("PHARM-"), (F.rand() * 20).cast("int").cast("string")))
            .withColumn("refills_remaining", (F.rand() * 12).cast("int"))
            .withColumn("status",
                F.when((F.col("med_type").isin(["ibuprofen", "albuterol"])) & 
                       (F.col("end_date") < F.current_date()), F.lit("completed"))
                 .when(F.rand() < 0.05, F.lit("stopped"))
                 .when(F.rand() < 0.08, F.lit("discontinued"))
                 .otherwise(F.lit("active")))
            .withColumn("reason",
                F.when(F.col("med_type") == "lisinopril", F.lit("I10"))
                 .when(F.col("med_type") == "metformin", F.lit("E11.9"))
                 .when(F.col("med_type") == "atorvastatin", F.lit("E78.5"))
                 .when(F.col("med_type") == "amlodipine", F.lit("I10"))
                 .when(F.col("med_type") == "levothyroxine", F.lit("E03.9"))
                 .when(F.col("med_type") == "albuterol", F.lit("J45.909"))
                 .otherwise(F.lit("M79.3")))
            .withColumn("ingestion_timestamp", F.current_timestamp())
            .select(
                "medication_id", "patient_id", "encounter_id", "medication_code",
                "medication_name", "dosage", "route", "start_date", "end_date",
                "prescriber_id", "pharmacy_id", "refills_remaining", "status",
                "reason", "ingestion_timestamp"
            )
    )
