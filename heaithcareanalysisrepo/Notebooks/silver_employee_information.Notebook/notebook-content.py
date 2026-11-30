# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "9cdb42d7-e86c-4150-8c70-09354ae084f6",
# META       "default_lakehouse_name": "lk_employees",
# META       "default_lakehouse_workspace_id": "c72218a8-b7b6-4a42-bc69-202ae2815b10",
# META       "known_lakehouses": [
# META         {
# META           "id": "9cdb42d7-e86c-4150-8c70-09354ae084f6"
# META         }
# META       ]
# META     },
# META     "warehouse": {
# META       "default_warehouse": "4132dda6-0291-4650-9ecb-7882cf42fa7c",
# META       "known_warehouses": [
# META         {
# META           "id": "4132dda6-0291-4650-9ecb-7882cf42fa7c",
# META           "type": "Lakewarehouse"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# ### Step 1 — Read the Bronze table

# CELL ********************

# Read the HR Job Change dataset from Bronze
df = spark.read.table("bronze.employees_information")

# Display total records
print("Total rows:", df.count())

# Display total columns
print("Total columns:", len(df.columns))

# Display column names
print("Columns:", df.columns)

# Display schema
df.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 2 — Data profiling

# CELL ********************

from pyspark.sql.functions import col, count, when

# 1. Check null values in every column
null_counts = df.select([
    count(when(col(c).isNull(), c)).alias(c)
    for c in df.columns
])

print("Null values by column:")
null_counts.show(truncate=False)


# 2. Check duplicate enrollee IDs
duplicate_count = (
    df.groupBy("enrollee_id")
      .count()
      .filter(col("count") > 1)
      .count()
)

print("Duplicate enrollee IDs:", duplicate_count)


# 3. Check distinct values in categorical columns
categorical_columns = [
    "city",
    "gender",
    "relevent_experience",
    "enrolled_university",
    "education_level",
    "major_discipline",
    "experience",
    "company_size",
    "company_type",
    "last_new_job"
]

for column_name in categorical_columns:
    print(f"\nDistinct values in {column_name}:")
    df.select(column_name).distinct().show(50, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 3 — Replace NULLs with Unknown

# CELL ********************

from pyspark.sql.functions import col, when
from pyspark.sql.functions import count

# Columns where missing values should be replaced
columns_to_clean = [
    "gender",
    "enrolled_university",
    "education_level",
    "major_discipline",
    "experience",
    "company_size",
    "company_type",
    "last_new_job"
]

# Replace NULL values with Unknown
for column_name in columns_to_clean:
    df = df.withColumn(
        column_name,
        when(
            col(column_name).isNull(),
            "Unknown"
        ).otherwise(col(column_name))
    )

print("NULL replacement completed")

# Verify remaining NULL values
df.select([
    count(when(col(c).isNull(), c)).alias(c)
    for c in df.columns
]).show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 4 — Standardise column names

# CELL ********************

import re

for old_name in df.columns:
    new_name = re.sub(r'([a-z0-9])([A-Z])', r'\1_\2', old_name)
    new_name = re.sub(r'[^a-zA-Z0-9]+', '_', new_name)
    new_name = new_name.lower().strip('_')

    if old_name != new_name:
        df = df.withColumnRenamed(old_name, new_name)

print("Column names standardised:")
print(df.columns)

df.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 5 — Separate sensitive and non-sensitive columns

# CELL ********************

sensitive_columns = [
    "enrollee_id",
    "city",
    "gender",
    "education_level",
    "experience"
]

non_sensitive_columns = [
    column for column in df.columns
    if column not in sensitive_columns
]

df_sensitive = df.select(sensitive_columns)
df_non_sensitive = df.select(non_sensitive_columns)

print("Sensitive columns:", df_sensitive.columns)
print("Non-sensitive columns:", df_non_sensitive.columns)

print("Sensitive rows:", df_sensitive.count())
print("Non-sensitive rows:", df_non_sensitive.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 6 — Write in the lakehouse tables

# CELL ********************

# write non_sesitive
df_non_sensitive.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("silver.hr_job_change")

#  write sensitive
df_sensitive.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("silver_sensitive.employee_information")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
