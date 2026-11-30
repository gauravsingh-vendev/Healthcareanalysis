# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "b9564245-12d9-40a3-a807-7c1c14192c73",
# META       "default_lakehouse_name": "monitoring_lakehouse",
# META       "default_lakehouse_workspace_id": "c72218a8-b7b6-4a42-bc69-202ae2815b10",
# META       "known_lakehouses": [
# META         {
# META           "id": "b9564245-12d9-40a3-a807-7c1c14192c73"
# META         },
# META         {
# META           "id": "79c59039-044b-403a-87fc-2eac14230a23"
# META         },
# META         {
# META           "id": "b38f1705-d321-453c-b9f9-9c44a8b2659f"
# META         }
# META       ]
# META     },
# META     "warehouse": {
# META       "default_warehouse": "c498271c-1367-4ad9-81ce-37bb16282880",
# META       "known_warehouses": [
# META         {
# META           "id": "c498271c-1367-4ad9-81ce-37bb16282880",
# META           "type": "Lakewarehouse"
# META         },
# META         {
# META           "id": "60bd6109-031c-49c9-a6f3-750942c6e858",
# META           "type": "Lakewarehouse"
# META         },
# META         {
# META           "id": "662f84b0-02ac-498d-b71b-2742a9468d09",
# META           "type": "Lakewarehouse"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# ## Healthcare Pipeline

# CELL ********************

df = spark.read.table("healthcare_lakehouse.dbo.bronze_healthcare_visits")

print("Bronze table row count:", df.count())
df.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from datetime import datetime
from pyspark.sql.types import (
    StructType, StructField, StringType,
    LongType, TimestampType
)

pipeline_name = "healthcare_pipeline"

tables = [
    ("Bronze", "healthcare_lakehouse.dbo.bronze_healthcare_visits"),
    ("Silver", "healthcare_lakehouse.dbo.silver_healthcare_visits"),
    ("Gold", "healthcare_lakehouse.dbo.gold_patient_condition_summary"),
    ("Gold", "healthcare_lakehouse.dbo.gold_department_revenue"),
    ("Gold", "healthcare_lakehouse.dbo.gold_insurance_revenue"),
    ("Gold", "healthcare_lakehouse.dbo.gold_doctor_performance"),
    ("Gold", "healthcare_lakehouse.dbo.gold_monthly_admissions")
]

schema = StructType([
    StructField("pipeline_name", StringType(), True),
    StructField("layer_name", StringType(), True),
    StructField("table_name", StringType(), True),
    StructField("row_count", LongType(), True),
    StructField("invalid_row_count", LongType(), True),
    StructField("duplicate_row_count", LongType(), True),
    StructField("run_id", StringType(), True),
    StructField("snapshot_timestamp", TimestampType(), True)
])

snapshot_time = datetime.utcnow()
snapshot_rows = []

for layer_name, full_table_name in tables:
    row_count = spark.read.table(full_table_name).count()
    table_name = full_table_name.split(".")[-1]

    snapshot_rows.append((
        pipeline_name,
        layer_name,
        table_name,
        row_count,
        None,
        None,
        None,
        snapshot_time
    ))

snapshot_df = spark.createDataFrame(snapshot_rows, schema=schema)

snapshot_df.write.format("delta").mode("append").saveAsTable(
    "data_summary_snapshot"
)

print(f"Saved {len(snapshot_rows)} snapshot records.")
display(snapshot_df)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.window import Window

snapshot_df = spark.read.table("data_summary_snapshot")

window_spec = Window.partitionBy(
    "pipeline_name", "table_name"
).orderBy(F.col("snapshot_timestamp").desc())

latest_snapshot = (
    snapshot_df
    .filter(F.col("pipeline_name") == "healthcare_pipeline")
    .withColumn("rn", F.row_number().over(window_spec))
    .filter(F.col("rn") == 1)
    .drop("rn")
    .orderBy("layer_name", "table_name")
)

display(latest_snapshot)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Hospital General Information Pipeline

# CELL ********************

from pyspark.sql import Row
from pyspark.sql.types import (
    StructType, StructField, StringType,
    LongType, TimestampType
)
from datetime import datetime

pipeline_name = "hospital_general_information"
lakehouse = "lakehouse_hospital_general_information"

tables = [
    ("Bronze", "HCAHPS_Hospital"),
    ("Bronze", "Hospital_General_Information"),
    ("Bronze", "healthcare_incremental"),
    ("Silver", "HCAHPS_Hospital"),
    ("Silver", "Hospital_General_Information"),
    ("Gold", "hcahps_data_quality"),
    ("Gold", "hcahps_survey_details"),
    ("Gold", "hospital_overview"),
    ("Gold", "hospital_survey_summary"),
    ("Gold", "hospital_survey_summary_v2")
]

snapshot_rows = []

for layer_name, table_name in tables:
    full_table_name = (
        f"{lakehouse}.{layer_name}.{table_name}"
    )

    try:
        df = spark.read.table(full_table_name)
        row_count = df.count()

        snapshot_rows.append(Row(
            pipeline_name=pipeline_name,
            layer_name=layer_name,
            table_name=table_name,
            row_count=row_count,
            invalid_row_count=None,
            duplicate_row_count=None,
            run_id=None,
            snapshot_timestamp=datetime.utcnow()
        ))

        print(f"SUCCESS: {full_table_name} = {row_count} rows")

    except Exception as e:
        print(f"FAILED: {full_table_name}")
        print(str(e)[:300])

schema = StructType([
    StructField("pipeline_name", StringType(), True),
    StructField("layer_name", StringType(), True),
    StructField("table_name", StringType(), True),
    StructField("row_count", LongType(), True),
    StructField("invalid_row_count", LongType(), True),
    StructField("duplicate_row_count", LongType(), True),
    StructField("run_id", StringType(), True),
    StructField("snapshot_timestamp", TimestampType(), True)
])

if snapshot_rows:
    snapshot_df = spark.createDataFrame(
        snapshot_rows, schema=schema
    )

    snapshot_df.write.format("delta") \
        .mode("append") \
        .saveAsTable("data_summary_snapshot")

    print(f"\nSaved {len(snapshot_rows)} summary records.")
    display(snapshot_df.orderBy("layer_name", "table_name"))
else:
    print("No records saved. Check the failed table references.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from datetime import datetime
from pyspark.sql.types import (
    StructType, StructField, StringType,
    LongType, TimestampType
)

pipeline_name = "hospital_general_information"
run_timestamp = datetime.utcnow()

# Replace 0 with each actual count from your SQL query
gold_counts = [
    ("hcahps_data_quality", 325720),
    ("hcahps_survey_details", 325720),
    ("hospital_overview", 7819),
    ("hospital_survey_summary", 4790),
    ("hospital_survey_summary_v2", 4790)
]

schema = StructType([
    StructField("pipeline_name", StringType(), True),
    StructField("layer_name", StringType(), True),
    StructField("table_name", StringType(), True),
    StructField("row_count", LongType(), True),
    StructField("invalid_row_count", LongType(), True),
    StructField("duplicate_row_count", LongType(), True),
    StructField("run_id", StringType(), True),
    StructField("snapshot_timestamp", TimestampType(), True)
])

rows = [
    (
        pipeline_name,
        "Gold",
        view_name,
        int(count),
        None,
        None,
        None,
        run_timestamp
    )
    for view_name, count in gold_counts
]

gold_snapshot_df = spark.createDataFrame(rows, schema)

gold_snapshot_df.write.format("delta") \
    .mode("append") \
    .saveAsTable("data_summary_snapshot")

display(gold_snapshot_df)
print("Saved 5 Gold view snapshots.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.window import Window

snapshot_df = spark.read.table("data_summary_snapshot")

window_spec = Window.partitionBy(
    "pipeline_name", "layer_name", "table_name"
).orderBy(F.col("snapshot_timestamp").desc())

latest_snapshot = (
    snapshot_df
    .filter(
        F.col("pipeline_name") == "hospital_general_information"
    )
    .withColumn("rn", F.row_number().over(window_spec))
    .filter(F.col("rn") == 1)
    .drop("rn")
    .orderBy("layer_name", "table_name")
)

display(latest_snapshot)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
