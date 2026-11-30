# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "79c59039-044b-403a-87fc-2eac14230a23",
# META       "default_lakehouse_name": "healthcare_lakehouse",
# META       "default_lakehouse_workspace_id": "c72218a8-b7b6-4a42-bc69-202ae2815b10",
# META       "known_lakehouses": [
# META         {
# META           "id": "79c59039-044b-403a-87fc-2eac14230a23"
# META         }
# META       ]
# META     },
# META     "warehouse": {
# META       "default_warehouse": "60bd6109-031c-49c9-a6f3-750942c6e858",
# META       "known_warehouses": [
# META         {
# META           "id": "60bd6109-031c-49c9-a6f3-750942c6e858",
# META           "type": "Lakewarehouse"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Reads Bronze.hr_employees and shows 10 rows

# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!
df = spark.read.table("Bronze.hr_employees")

# Display the first 10 rows
display(df.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Load_Bronze_And_Count

# CELL ********************

from pyspark.sql import functions as F

df = spark.read.table("Bronze.hr_employees")
silver_df = df
print("Bronze Count:", silver_df.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Standardize_Text_Columns

# CELL ********************


for c in ["first_name", "last_name"]:
    silver_df = silver_df.withColumn(c, F.initcap(F.trim(F.col(c))))


for c in ["employee_code", "department", "job_title", "employment_status",
          "pay_frequency", "gender"]:
    silver_df = silver_df.withColumn(c, F.trim(F.col(c)))


silver_df = silver_df.withColumn("work_location_state", F.upper(F.trim(F.col("work_location_state"))))


silver_df = silver_df.withColumn("email", F.lower(F.trim(F.col("email"))))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Handle_Missing_Insurance_Provider

# CELL ********************

silver_df = silver_df.withColumn(
    "insurance_provider",
    F.when(F.trim(F.col("insurance_provider")).isNull() | (F.trim(F.col("insurance_provider")) == ""), F.lit("Unknown"))
     .otherwise(F.trim(F.col("insurance_provider")))
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Clean_Phone_And_Flag_Invalid

# CELL ********************


silver_df = silver_df.withColumn(
    "phone_number",
    F.regexp_replace(F.col("phone_number").cast("string"), "[^0-9]", "")
)


silver_df = silver_df.withColumn(
    "invalid_phone_flag",
    F.when(F.length(F.col("phone_number")) != 10, F.lit("Y")).otherwise(F.lit("N"))
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Parse_And_Clean_Dates

# CELL ********************

for c in ["date_of_birth", "hire_date", "termination_date"]:
    s = F.col(c).cast("string")
    silver_df = silver_df.withColumn(
        c + "_clean",
        F.coalesce(
            F.to_date(s, "yyyy-MM-dd"),
            F.to_date(s, "MM/dd/yyyy"),
            F.to_date(s, "dd-MMM-yyyy")
        )
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Cast_Salary_To_Decimal

# CELL ********************

silver_df = silver_df.withColumn("annual_salary", F.col("annual_salary").cast("decimal(18,2)"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Remove_Duplicate_Employees

# CELL ********************

silver_df = silver_df.dropDuplicates(["employee_id"])

print("Silver Count:", silver_df.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("SELECT COUNT(*) AS total_rows FROM Silver.hr_employees").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Mask_Email_And_Phone

# CELL ********************

# --- Masking helpers ---

# Email: keep first 2 chars of local part + domain  ->  jo*****@gmail.com
silver_df = silver_df.withColumn(
    "email_masked",
    F.when(
        F.col("email").isNull() | ~F.col("email").contains("@"),
        F.lit(None)
    ).otherwise(
        F.concat(
            F.substring(F.split(F.col("email"), "@").getItem(0), 1, 2),
            F.lit("*****@"),
            F.split(F.col("email"), "@").getItem(1)
        )
    )
)

# Phone: show only last 4 digits  ->  ******1234
silver_df = silver_df.withColumn(
    "phone_masked",
    F.when(
        F.col("phone_number").isNull() | (F.length("phone_number") < 4),
        F.lit(None)
    ).otherwise(
        F.concat(
            F.lit("******"),
            F.substring(F.col("phone_number"), -4, 4)
        )
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Validate_Masking

# CELL ********************

display(
    silver_df.select("email", "email_masked", "phone_number", "phone_masked").limit(20)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Save_Silver_Table & Drop_Raw_PII_Columns

# CELL ********************

# Remove raw PII, keep only masked versions
silver_final_df = silver_df.drop("email", "phone_number")

spark.sql("CREATE SCHEMA IF NOT EXISTS Silver")

(silver_final_df.write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("Silver.hr_employees"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
