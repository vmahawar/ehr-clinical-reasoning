"""Bronze Layer: Raw Patient Data Ingestion

Ingests raw patient demographic data from healthcare sources.
This layer stores data as-is without transformations for audit and reproducibility.

TODO: Replace with Auto Loader when real data is available.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(
    name="healthcare.bronze.bronze_patients",
    comment="Raw patient demographic data from source systems",
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.zOrderCols": "patient_id"
    }
)
def bronze_patients():
    return (
        spark.readStream
            .format("rate")
            .option("rowsPerSecond", 1)
            .option("numPartitions", 2)
            .load()
            .withColumn("patient_id", F.concat(F.lit("PAT-"), F.col("value").cast("string")))
            .withColumn("first_name",
                F.when(F.rand() < 0.2, F.lit("John"))
                 .when(F.rand() < 0.4, F.lit("Jane"))
                 .when(F.rand() < 0.6, F.lit("Michael"))
                 .when(F.rand() < 0.8, F.lit("Sarah"))
                 .otherwise(F.lit("David")))
            .withColumn("last_name",
                F.when(F.rand() < 0.2, F.lit("Smith"))
                 .when(F.rand() < 0.4, F.lit("Johnson"))
                 .when(F.rand() < 0.6, F.lit("Williams"))
                 .when(F.rand() < 0.8, F.lit("Brown"))
                 .otherwise(F.lit("Jones")))
            .withColumn("birthdate",
                F.date_sub(F.current_date(), (F.rand() * 36500).cast("int")))
            .withColumn("gender",
                F.when(F.rand() < 0.48, F.lit("M"))
                 .when(F.rand() < 0.96, F.lit("F"))
                 .otherwise(F.lit("O")))
            .withColumn("race",
                F.when(F.rand() < 0.2, F.lit("White"))
                 .when(F.rand() < 0.4, F.lit("Black"))
                 .when(F.rand() < 0.6, F.lit("Asian"))
                 .when(F.rand() < 0.8, F.lit("Hispanic"))
                 .otherwise(F.lit("Other")))
            .withColumn("city",
                F.when(F.rand() < 0.25, F.lit("New York"))
                 .when(F.rand() < 0.5, F.lit("Los Angeles"))
                 .when(F.rand() < 0.75, F.lit("Chicago"))
                 .otherwise(F.lit("Houston")))
            .withColumn("state",
                F.when(F.rand() < 0.25, F.lit("NY"))
                 .when(F.rand() < 0.5, F.lit("CA"))
                 .when(F.rand() < 0.75, F.lit("IL"))
                 .otherwise(F.lit("TX")))
            .withColumn("zip",
                F.concat(F.lit("0"), (F.rand() * 99999).cast("int").cast("string")))
            .withColumn("ingestion_timestamp", F.current_timestamp())
            .select(
                "patient_id", "first_name", "last_name", "birthdate",
                "gender", "race", "city", "state", "zip", "ingestion_timestamp"
            )
    )
