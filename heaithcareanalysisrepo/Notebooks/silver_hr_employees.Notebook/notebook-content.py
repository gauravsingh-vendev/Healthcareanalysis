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

# ### Step 1: Read Bronze table

# CELL ********************

df = spark.read.table("bronze.hr_employees")

print("Total rows:", df.count())
print("Total columns:", len(df.columns))

df.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 2: Remove unnecessary constant columns

# CELL ********************

df = df.drop(
    "EmployeeCount",
    "Over18",
    "StandardHours"
)

print("Columns after removing constant fields:", len(df.columns))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 3: Standardise all column names

# CELL ********************

import re

# Convert column names to proper snake_case
for old_name in df.columns:

    # Insert underscore between lowercase/digit and uppercase
    new_name = re.sub(r'([a-z0-9])([A-Z])', r'\1_\2', old_name)

    # Convert to lowercase
    new_name = new_name.lower()

    # Replace spaces and special characters with underscores
    new_name = re.sub(r'[^a-z0-9]+', '_', new_name)

    # Remove leading and trailing underscores
    new_name = new_name.strip('_')

    df = df.withColumnRenamed(old_name, new_name)

print("Column names standardised successfully")

df.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 4: Separate sensitive and non-sensitive columns

# CELL ********************

sensitive_columns = [
    "employee_number",
    "age",
    "gender",
    "marital_status",
    "monthly_income",
    "monthly_rate",
    "percent_salary_hike",
    "stock_option_level",
    "distance_from_home",
    "work_life_balance"
]

non_sensitive_columns = [
    column for column in df.columns
    if column not in sensitive_columns
]

df_sensitive = df.select(sensitive_columns)

df_non_sensitive = df.select(non_sensitive_columns)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 5: Validate the transformation

# CELL ********************

print("Non-sensitive rows:", df_non_sensitive.count())
print("Non-sensitive columns:", len(df_non_sensitive.columns))

print("Sensitive rows:", df_sensitive.count())
print("Sensitive columns:", len(df_sensitive.columns))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Step 6: Write the table into lakehouse

# CELL ********************

# create scehema

spark.sql("CREATE SCHEMA IF NOT EXISTS silver")

df_non_sensitive.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("silver.hr_employees")

print("Non-sensitive HR table created successfully")

#create schema

spark.sql("CREATE SCHEMA IF NOT EXISTS silver_sensitive")

df_sensitive.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("silver_sensitive.hr_employees")

print("Sensitive HR table created successfully")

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
