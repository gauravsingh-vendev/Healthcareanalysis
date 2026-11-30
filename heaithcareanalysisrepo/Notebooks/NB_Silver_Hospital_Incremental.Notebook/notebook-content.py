# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "b38f1705-d321-453c-b9f9-9c44a8b2659f",
# META       "default_lakehouse_name": "lakehouse_hospital_general_information",
# META       "default_lakehouse_workspace_id": "c72218a8-b7b6-4a42-bc69-202ae2815b10",
# META       "known_lakehouses": [
# META         {
# META           "id": "b38f1705-d321-453c-b9f9-9c44a8b2659f"
# META         }
# META       ]
# META     },
# META     "warehouse": {
# META       "default_warehouse": "662f84b0-02ac-498d-b71b-2742a9468d09",
# META       "known_warehouses": [
# META         {
# META           "id": "662f84b0-02ac-498d-b71b-2742a9468d09",
# META           "type": "Lakewarehouse"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# ### Cell 1 — Read the Bronze table

# CELL ********************


from pyspark.sql import functions as F

# Read the incremental Bronze table
bronze_df = spark.read.table("Bronze.healthcare_incremental")

# Check the row count and schema
print("Bronze row count:", bronze_df.count())

bronze_df.printSchema()

display(bronze_df.limit(10))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 3 — Clean and validate the Bronze data

# CELL ********************


from pyspark.sql import functions as F

# Clean the incremental Bronze records
silver_df = (
    bronze_df
    # Remove duplicate source records
    .dropDuplicates(["Source_Row_ID"])

    # Trim extra spaces from text columns
    .withColumn("Facility_ID", F.trim(F.col("Facility_ID")))
    .withColumn("Facility_Name", F.trim(F.col("Facility_Name")))
    .withColumn("Address", F.trim(F.col("Address")))
    .withColumn("City_Town", F.trim(F.col("City_Town")))
    .withColumn("State", F.upper(F.trim(F.col("State"))))

    # Standardize ZIP code as text
    .withColumn("ZIP_Code", F.trim(F.col("ZIP_Code").cast("string")))

    # Convert emergency services to a consistent value
    .withColumn(
        "Emergency_Services",
        F.when(
            F.col("Emergency_Services").cast("string").isin("1", "true", "True"),
            F.lit("Yes")
        ).when(
            F.col("Emergency_Services").cast("string").isin("0", "false", "False"),
            F.lit("No")
        ).otherwise(F.lit("Unknown"))
    )

    # Convert overall rating to an integer, allowing invalid values to become null
    .withColumn(
        "Hospital_overall_rating",
        F.expr("try_cast(Hospital_overall_rating AS INT)")
    )

    # Ensure the created date has the correct data type
    .withColumn(
        "Record_Created_Date",
        F.to_date(F.col("Record_Created_Date"))
    )
)

print("Silver rows after cleaning:", silver_df.count())
display(silver_df.limit(10))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 4 — Check the existing Silver table schema

# CELL ********************


# Inspect the existing Silver table
target_df = spark.read.table("Silver.hospital_general_information")

print("Existing Silver table schema:")
target_df.printSchema()

print("Existing Silver column count:", len(target_df.columns))
print("Incremental DataFrame column count:", len(silver_df.columns))

print("Columns in incremental data but not in Silver:")
print(sorted(set(silver_df.columns) - set(target_df.columns)))

print("Columns in Silver but not in incremental data:")
print(sorted(set(target_df.columns) - set(silver_df.columns)))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql import functions as F

target_table = "Silver.hospital_general_information"

# Read the existing Silver table to get its schema
target_df = spark.read.table(target_table)

# Map incremental hospital data to the existing 38-column schema
incremental_mapped_df = silver_df.select(
    F.col("Facility_ID").cast("string").alias("Facility_ID"),
    F.col("Facility_Name").cast("string").alias("Facility_Name"),
    F.col("Address").cast("string").alias("Address"),
    F.col("City_Town").cast("string").alias("City_Town"),
    F.col("State").cast("string").alias("State"),
    F.expr("try_cast(ZIP_Code AS INT)").alias("ZIP_Code"),
    F.col("County_Parish").cast("string").alias("County_Parish"),
    F.col("Telephone_Number").cast("string").alias("Telephone_Number"),
    F.col("Hospital_Type").cast("string").alias("Hospital_Type"),
    F.col("Hospital_Ownership").cast("string").alias("Hospital_Ownership"),
    F.when(F.col("Emergency_Services") == "Yes", True)
     .when(F.col("Emergency_Services") == "No", False)
     .otherwise(F.lit(None).cast("boolean"))
     .alias("Emergency_Services"),
    F.lit(None).cast("string").alias(
        "Meets_criteria_for_birthing_friendly_designation"
    ),
    F.col("Hospital_overall_rating").cast("int").alias(
        "Hospital_overall_rating"
    ),
    F.lit(None).cast("string").alias("Hospital_overall_rating_footnote"),
    F.lit(None).cast("int").alias("MORT_Group_Measure_Count"),
    F.lit(None).cast("int").alias("Count_of_Facility_MORT_Measures"),
    F.lit(None).cast("int").alias("Count_of_MORT_Measures_Better"),
    F.lit(None).cast("int").alias("Count_of_MORT_Measures_No_Different"),
    F.lit(None).cast("int").alias("Count_of_MORT_Measures_Worse"),
    F.lit(None).cast("short").alias("MORT_Group_Footnote"),
    F.lit(None).cast("int").alias("Safety_Group_Measure_Count"),
    F.lit(None).cast("int").alias("Count_of_Facility_Safety_Measures"),
    F.lit(None).cast("int").alias("Count_of_Safety_Measures_Better"),
    F.lit(None).cast("int").alias("Count_of_Safety_Measures_No_Different"),
    F.lit(None).cast("int").alias("Count_of_Safety_Measures_Worse"),
    F.lit(None).cast("short").alias("Safety_Group_Footnote"),
    F.lit(None).cast("int").alias("READM_Group_Measure_Count"),
    F.lit(None).cast("int").alias("Count_of_Facility_READM_Measures"),
    F.lit(None).cast("int").alias("Count_of_READM_Measures_Better"),
    F.lit(None).cast("int").alias("Count_of_READM_Measures_No_Different"),
    F.lit(None).cast("int").alias("Count_of_READM_Measures_Worse"),
    F.lit(None).cast("short").alias("READM_Group_Footnote"),
    F.lit(None).cast("int").alias("Pt_Exp_Group_Measure_Count"),
    F.lit(None).cast("int").alias("Count_of_Facility_Pt_Exp_Measures"),
    F.lit(None).cast("short").alias("Pt_Exp_Group_Footnote"),
    F.lit(None).cast("int").alias("TE_Group_Measure_Count"),
    F.lit(None).cast("int").alias("Count_of_Facility_TE_Measures"),
    F.lit(None).cast("short").alias("TE_Group_Footnote")
)

# Arrange columns exactly like the target table
incremental_mapped_df = incremental_mapped_df.select(*target_df.columns)

print("Mapped columns:", len(incremental_mapped_df.columns))
print("Target columns:", len(target_df.columns))
print("Rows prepared:", incremental_mapped_df.count())

display(incremental_mapped_df.limit(5))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from delta.tables import DeltaTable
from pyspark.sql import functions as F

target_table = "Silver.hospital_general_information"

# Read existing Facility_ID values
existing_ids = (
    spark.read.table(target_table)
    .select("Facility_ID")
    .filter(F.col("Facility_ID").isNotNull())
    .distinct()
)

# Keep only facilities not already present in Silver
new_records = (
    incremental_mapped_df
    .join(existing_ids, on="Facility_ID", how="left_anti")
)

new_count = new_records.count()

print("New facilities to append:", new_count)

if new_count > 0:
    (
        new_records
        .write
        .format("delta")
        .mode("append")
        .saveAsTable(target_table)
    )
    print("New facilities appended successfully.")
else:
    print("No new facilities to append.")

print(
    "Total rows in Silver:",
    spark.read.table(target_table).count()
)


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
