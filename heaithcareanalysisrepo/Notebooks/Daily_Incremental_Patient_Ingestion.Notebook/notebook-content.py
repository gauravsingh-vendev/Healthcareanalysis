# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "b340f2f0-fb9a-4493-9c6e-752b6a23ef55",
# META       "default_lakehouse_name": "lk_patients",
# META       "default_lakehouse_workspace_id": "c72218a8-b7b6-4a42-bc69-202ae2815b10",
# META       "known_lakehouses": [
# META         {
# META           "id": "b340f2f0-fb9a-4493-9c6e-752b6a23ef55"
# META         }
# META       ]
# META     },
# META     "warehouse": {
# META       "default_warehouse": "62a5dc52-cd64-4f6a-9dab-3978cf8ab24b",
# META       "known_warehouses": [
# META         {
# META           "id": "62a5dc52-cd64-4f6a-9dab-3978cf8ab24b",
# META           "type": "Lakewarehouse"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************


from pyspark.sql.functions import col, to_date, lit
from datetime import datetime
from zoneinfo import ZoneInfo

# --------------------------------------------------
# 1. Automatically get today's date (India time)
# --------------------------------------------------

today = datetime.now(ZoneInfo("Asia/Kolkata")).date().isoformat()

print("Processing Batch Date:", today)

# --------------------------------------------------
# 2. Read incremental CSV from Lakehouse Files
# --------------------------------------------------

df = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)
    .csv("Files/incremental_patient_records.csv")
)

# --------------------------------------------------
# 3. Filter only today's incremental records
# --------------------------------------------------

today_df = df.filter(
    to_date(col("Batch_Date"), "yyyy-MM-dd") == lit(today)
)

total_records = today_df.count()

print("Today's records:", total_records)

# --------------------------------------------------
# 4. Stop if no records are available
# --------------------------------------------------

if total_records == 0:
    print("No records found for today's batch.")
else:

    # --------------------------------------------------
    # 5. Display operation-wise record counts
    # --------------------------------------------------

    display(
        today_df.groupBy("Operation_Type")
        .count()
        .orderBy("Operation_Type")
    )

    # --------------------------------------------------
    # 6. Create or update Bronze incremental table
    # --------------------------------------------------

    target_table = "bronze.incremental_patient"

    if spark.catalog.tableExists(target_table):

        # Remove today's previous batch before reloading.
        # This prevents duplicate ingestion if today's
        # notebook is executed again.

        spark.sql(f"""
            DELETE FROM {target_table}
            WHERE TO_DATE(Batch_Date, 'yyyy-MM-dd') = DATE '{today}'
        """)

    # Append today's records
    (
        today_df.write
        .format("delta")
        .mode("append")
        .saveAsTable(target_table)
    )

    print("Successfully loaded today's incremental batch.")

    # --------------------------------------------------
    # 7. Verify target table
    # --------------------------------------------------

    print("Records loaded for today:")

    display(
        spark.table(target_table)
        .filter(
            to_date(col("Batch_Date"), "yyyy-MM-dd") == lit(today)
        )
        .groupBy("Operation_Type")
        .count()
    )


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
