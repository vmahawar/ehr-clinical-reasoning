from pyspark import pipelines as dp
from pyspark.sql import functions as F
from datetime import timedelta

@dp.table(
    name="healthcare.bronze.bronze_encounters",
    comment="Raw encounter/visit data from healthcare systems",
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.zOrderCols": "encounter_id,patient_id"
    }
)
def bronze_encounters():
    return (
        spark.readStream
            .format("rate")
            .option("rowsPerSecond", 2)
            .option("numPartitions", 2)
            .load()
            .withColumn("encounter_id", F.concat(F.lit("ENC-"), F.col("value").cast("string")))
            .withColumn("patient_id", F.concat(F.lit("PAT-"), (F.rand() * 100).cast("int").cast("string")))
            .withColumn("encounter_class",
                F.when(F.rand() < 0.85, F.lit("ambulatory"))
                 .when(F.rand() < 0.95, F.lit("emergency"))
                 .otherwise(F.lit("inpatient")))
            .withColumn("start_time",
                (F.unix_timestamp(F.current_timestamp()) - (F.rand() * 86400 * 30).cast("long")).cast("timestamp"))
            .withColumn("encounter_type",
                F.when(F.col("encounter_class") == "ambulatory",
                    F.when(F.rand() < 0.4, F.lit("General Checkup"))
                     .when(F.rand() < 0.7, F.lit("Follow-up Visit"))
                     .otherwise(F.lit("Specialist Consultation")))
                 .when(F.col("encounter_class") == "emergency",
                    F.when(F.rand() < 0.5, F.lit("Chest Pain"))
                     .otherwise(F.lit("Injury/Trauma")))
                 .otherwise(F.lit("Surgery/Procedure")))
            .withColumn("duration_minutes",
                F.when(F.col("encounter_class") == "inpatient", (1 + F.rand() * 6) * 24 * 60)
                 .when(F.col("encounter_class") == "emergency", (2 + F.rand() * 6) * 60)
                 .otherwise(15 + F.rand() * 45))
            .withColumn("end_time",
                (F.unix_timestamp(F.col("start_time")) + (F.col("duration_minutes") * 60)).cast("timestamp"))
            .withColumn("reason_code",
                F.when(F.rand() < 0.2, F.lit("I10"))
                 .when(F.rand() < 0.4, F.lit("E11.9"))
                 .when(F.rand() < 0.6, F.lit("J44.9"))
                 .when(F.rand() < 0.8, F.lit("M79.3"))
                 .otherwise(F.lit("Z00.00")))
            .withColumn("reason_description",
                F.when(F.rand() < 0.2, F.lit("Essential Hypertension"))
                 .when(F.rand() < 0.4, F.lit("Type 2 Diabetes Mellitus"))
                 .when(F.rand() < 0.6, F.lit("Chronic Obstructive Pulmonary Disease"))
                 .when(F.rand() < 0.8, F.lit("Myalgia (Muscle Pain)"))
                 .otherwise(F.lit("General Health Examination")))
            .withColumn("provider_id", F.concat(F.lit("PROV-"), (F.rand() * 50).cast("int").cast("string")))
            .withColumn("facility_id", F.concat(F.lit("FAC-"), (F.rand() * 10).cast("int").cast("string")))
            .withColumn("ingestion_timestamp", F.current_timestamp())
            .select(
                "encounter_id", "patient_id", "encounter_class", "encounter_type",
                "start_time", "end_time", "reason_code", "reason_description",
                "provider_id", "facility_id", "ingestion_timestamp"
            )
    )
