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
# META     }
# META   }
# META }

# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# patient summary
silver_df = spark.read.table("silver_healthcare_visits")

gold_condition = (
    silver_df
    .groupBy("medical_condition")
    .count()
    .withColumnRenamed("count", "patient_count")
)

gold_condition.write.mode("overwrite").saveAsTable(
    "gold_patient_condition_summary"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#department revenue
from pyspark.sql.functions import sum

gold_department = (
    silver_df
    .groupBy("department")
    .agg(
        sum("billing_amount").alias("total_revenue")
    )
)

gold_department.write.mode("overwrite").saveAsTable(
    "gold_department_revenue"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# insurance provider revenue
gold_insurance = (
    silver_df
    .groupBy("insurance_provider")
    .agg(
        sum("billing_amount").alias("total_revenue")
    )
)

gold_insurance.write.mode("overwrite").saveAsTable(
    "gold_insurance_revenue"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# doctor performance
gold_doctor = (
    silver_df
    .groupBy("doctor_name")
    .count()
    .withColumnRenamed(
        "count",
        "patients_seen"
    )
)

gold_doctor.write.mode("overwrite").saveAsTable(
    "gold_doctor_performance"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import year, month

gold_admissions = (
    silver_df
    .groupBy(
        year("admission_date").alias("year"),
        month("admission_date").alias("month")
    )
    .count()
)

gold_admissions.write.mode("overwrite").saveAsTable(
    "gold_monthly_admissions"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
