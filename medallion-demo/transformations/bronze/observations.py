from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(
    name="healthcare.bronze.bronze_observations",
    comment="Raw clinical observations and measurements",
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.zOrderCols": "patient_id,observation_date"
    }
)
def bronze_observations():
    return (
        spark.readStream
            .format("rate")
            .option("rowsPerSecond", 5)
            .option("numPartitions", 2)
            .load()
            .withColumn("observation_id", F.concat(F.lit("OBS-"), F.col("value").cast("string")))
            .withColumn("patient_id", F.concat(F.lit("PAT-"), (F.rand() * 100).cast("int").cast("string")))
            .withColumn("encounter_id", F.concat(F.lit("ENC-"), (F.rand() * 200).cast("int").cast("string")))
            .withColumn("observation_date",
                (F.unix_timestamp(F.current_timestamp()) - (F.rand() * 86400 * 30).cast("long")).cast("timestamp"))
            .withColumn("obs_type",
                F.when(F.rand() < 0.15, F.lit("blood_pressure"))
                 .when(F.rand() < 0.30, F.lit("heart_rate"))
                 .when(F.rand() < 0.45, F.lit("body_temperature"))
                 .when(F.rand() < 0.60, F.lit("glucose"))
                 .when(F.rand() < 0.75, F.lit("cholesterol"))
                 .when(F.rand() < 0.85, F.lit("weight"))
                 .otherwise(F.lit("height")))
            .withColumn("observation_code",
                F.when(F.col("obs_type") == "blood_pressure", F.lit("85354-9"))
                 .when(F.col("obs_type") == "heart_rate", F.lit("8867-4"))
                 .when(F.col("obs_type") == "body_temperature", F.lit("8310-5"))
                 .when(F.col("obs_type") == "glucose", F.lit("2339-0"))
                 .when(F.col("obs_type") == "cholesterol", F.lit("2093-3"))
                 .when(F.col("obs_type") == "weight", F.lit("29463-7"))
                 .otherwise(F.lit("8302-2")))
            .withColumn("observation_description",
                F.when(F.col("obs_type") == "blood_pressure", F.lit("Blood Pressure"))
                 .when(F.col("obs_type") == "heart_rate", F.lit("Heart Rate"))
                 .when(F.col("obs_type") == "body_temperature", F.lit("Body Temperature"))
                 .when(F.col("obs_type") == "glucose", F.lit("Glucose [Mass/volume] in Blood"))
                 .when(F.col("obs_type") == "cholesterol", F.lit("Cholesterol [Mass/volume] in Serum"))
                 .when(F.col("obs_type") == "weight", F.lit("Body Weight"))
                 .otherwise(F.lit("Body Height")))
            .withColumn("value_numeric",
                F.when(F.col("obs_type") == "heart_rate", 60 + F.rand() * 40)
                 .when(F.col("obs_type") == "body_temperature", 97.0 + F.rand() * 3)
                 .when(F.col("obs_type") == "glucose", 70 + F.rand() * 130)
                 .when(F.col("obs_type") == "cholesterol", 120 + F.rand() * 160)
                 .when(F.col("obs_type") == "weight", 100 + F.rand() * 150)
                 .when(F.col("obs_type") == "height", 60 + F.rand() * 20)
                 .otherwise(F.lit(None)))
            .withColumn("value_text",
                F.when(F.col("obs_type") == "blood_pressure",
                    F.concat((110 + F.rand() * 50).cast("int").cast("string"), F.lit("/"),
                           (70 + F.rand() * 30).cast("int").cast("string")))
                 .otherwise(F.lit(None)))
            .withColumn("unit",
                F.when(F.col("obs_type") == "blood_pressure", F.lit("mmHg"))
                 .when(F.col("obs_type") == "heart_rate", F.lit("beats/min"))
                 .when(F.col("obs_type") == "body_temperature", F.lit("degF"))
                 .when(F.col("obs_type") == "glucose", F.lit("mg/dL"))
                 .when(F.col("obs_type") == "cholesterol", F.lit("mg/dL"))
                 .when(F.col("obs_type") == "weight", F.lit("lbs"))
                 .otherwise(F.lit("inches")))
            .withColumn("reference_range",
                F.when(F.col("obs_type") == "blood_pressure", F.lit("120/80"))
                 .when(F.col("obs_type") == "heart_rate", F.lit("60-100"))
                 .when(F.col("obs_type") == "body_temperature", F.lit("97-99"))
                 .when(F.col("obs_type") == "glucose", F.lit("70-100"))
                 .when(F.col("obs_type") == "cholesterol", F.lit("<200"))
                 .otherwise(F.lit("varies")))
            .withColumn("abnormal_flag",
                F.when(F.col("obs_type") == "heart_rate",
                    F.when((F.col("value_numeric") < 60) | (F.col("value_numeric") > 100), F.lit("ABNORMAL"))
                     .otherwise(F.lit("NORMAL")))
                 .when(F.col("obs_type") == "glucose",
                    F.when(F.col("value_numeric") > 100, F.lit("HIGH"))
                     .otherwise(F.lit("NORMAL")))
                 .when(F.col("obs_type") == "cholesterol",
                    F.when(F.col("value_numeric") > 200, F.lit("HIGH"))
                     .otherwise(F.lit("NORMAL")))
                 .otherwise(F.lit("NORMAL")))
            .withColumn("ingestion_timestamp", F.current_timestamp())
            .select(
                "observation_id", "patient_id", "encounter_id", "observation_date",
                "observation_code", "observation_description", "value_numeric", "value_text",
                "unit", "reference_range", "abnormal_flag", "ingestion_timestamp"
            )
    )
