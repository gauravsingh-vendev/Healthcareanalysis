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
# META       "known_warehouses": []
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Read the HCAHPS source table from Bronze

# CELL ********************



hcahps_df = spark.read.table("Bronze.HCAHPS_Hospital")

print("Bronze HCAHPS row count:", hcahps_df.count())
print("Source columns:")
print(hcahps_df.columns)

hcahps_df.printSchema()
display(hcahps_df.limit(10))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 2: Clean the HCAHPS data

# CELL ********************


from pyspark.sql import functions as F
from pyspark.sql.types import StringType

silver_hcahps_df = hcahps_df

# Clean all text columns
for field in silver_hcahps_df.schema.fields:
    if isinstance(field.dataType, StringType):
        col_name = field.name

        silver_hcahps_df = silver_hcahps_df.withColumn(
            col_name,
            F.when(
                F.trim(F.col(f"`{col_name}`")) == "",
                F.lit(None)
            ).otherwise(F.trim(F.col(f"`{col_name}`")))
        )

# Remove only completely identical rows
silver_hcahps_df = silver_hcahps_df.dropDuplicates()

print("Bronze row count:", hcahps_df.count())
print("Silver row count after cleaning:", silver_hcahps_df.count())

display(silver_hcahps_df.limit(10))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 3: Check and convert numeric columns

# CELL ********************


# Inspect HCAHPS column names and data types
for field in silver_hcahps_df.schema.fields:
    print(field.name, ":", field.dataType)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 4: Convert numeric columns

# CELL ********************


from pyspark.sql import functions as F

# Convert survey ratings and percentage values to numeric types
silver_hcahps_df = (
    silver_hcahps_df
    .withColumn(
        "Patient_Survey_Star_Rating",
        F.expr("try_cast(`Patient_Survey_Star_Rating` AS INT)")
    )
    .withColumn(
        "HCAHPS_Answer_Percent",
        F.expr("try_cast(`HCAHPS_Answer_Percent` AS DOUBLE)")
    )
    .withColumn(
        "HCAHPS_Linear_Mean_Value",
        F.expr("try_cast(`HCAHPS_Linear_Mean_Value` AS DOUBLE)")
    )
)

print("Schema after numeric conversions:")
silver_hcahps_df.printSchema()

display(silver_hcahps_df.limit(10))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 5: Validate the data

# CELL ********************


from pyspark.sql import functions as F

# 1. Check missing or blank Facility_ID values
missing_facility_ids = silver_hcahps_df.filter(
    F.col("Facility_ID").isNull() |
    (F.trim(F.col("Facility_ID")) == "")
).count()

# 2. Count distinct hospitals
distinct_hospitals = silver_hcahps_df.select(
    "Facility_ID"
).filter(
    F.col("Facility_ID").isNotNull()
).distinct().count()

# 3. Count rows with missing survey measures
missing_measure_ids = silver_hcahps_df.filter(
    F.col("HCAHPS_Measure_ID").isNull() |
    (F.trim(F.col("HCAHPS_Measure_ID")) == "")
).count()

# 4. Display validation results
print("Silver HCAHPS row count:", silver_hcahps_df.count())
print("Missing Facility_ID rows:", missing_facility_ids)
print("Distinct hospitals:", distinct_hospitals)
print("Missing HCAHPS_Measure_ID rows:", missing_measure_ids)

display(
    silver_hcahps_df.filter(
        F.col("Facility_ID").isNull() |
        (F.trim(F.col("Facility_ID")) == "")
    ).limit(10)
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 6: Save the Silver HCAHPS table

# CELL ********************


silver_hcahps_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("Silver.HCAHPS_Hospital")

print("Silver HCAHPS table saved successfully.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 7: Verify the saved table

# CELL ********************


saved_hcahps_df = spark.read.table("Silver.HCAHPS_Hospital")

print("Saved Silver HCAHPS row count:", saved_hcahps_df.count())

saved_hcahps_df.printSchema()

display(saved_hcahps_df.limit(10))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
