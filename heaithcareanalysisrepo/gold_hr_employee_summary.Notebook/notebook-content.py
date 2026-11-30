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
# META       "known_warehouses": []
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

# Read cleaned employee data from Silver
silver_df = spark.read.table("Silver.hr_employees")

# Display sample records
display(silver_df.limit(10))

# Check the total record count
print("Silver record count:", silver_df.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import count, col

# Group employees by gender
gold_df = (
    silver_df
    .groupBy("gender")
    .agg(
        count("*").alias("employee_count")
    )
)

# Display the summary
display(gold_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Save the business summary as a Gold Delta table
gold_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("gold_hr_employee_summary")

print("Gold table created successfully")

display(
    spark.read.table("gold_hr_employee_summary")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
