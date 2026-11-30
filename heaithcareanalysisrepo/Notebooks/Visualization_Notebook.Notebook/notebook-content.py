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

# MARKDOWN ********************

# ###### <mark></mark>Revenue by department<mark></mark>

# CELL ********************

import matplotlib.pyplot as plt

df = spark.read.table("gold_department_revenue").toPandas()

plt.figure(figsize=(10,5))
plt.bar(df["department"], df["total_revenue"])
plt.xticks(rotation=45)
plt.title("Revenue by Department")
plt.ylabel("Revenue")
plt.show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# - Patient Summary<mark></mark>

# CELL ********************

import matplotlib.pyplot as plt

df = spark.read.table("gold_patient_condition_summary").toPandas()

plt.figure(figsize=(10,5))
plt.bar(df["medical_condition"], df["patient_count"])
plt.xticks(rotation=45)
plt.title("Patients by Medical Condition")
plt.ylabel("Patient Count")
plt.show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import matplotlib.pyplot as plt

df = spark.read.table("gold_insurance_revenue").toPandas()

plt.figure(figsize=(8,8))
plt.pie(
    df["total_revenue"],
    labels=df["insurance_provider"],
    autopct="%1.1f%%"
)
plt.title("Revenue by Insurance Provider")
plt.show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import matplotlib.pyplot as plt

df = spark.read.table("gold_monthly_admissions").toPandas()

df = df.sort_values(["year","month"])

plt.figure(figsize=(10,5))
plt.plot(df["month"], df["count"], marker="o")
plt.title("Monthly Admissions")
plt.xlabel("Month")
plt.ylabel("Admissions")
plt.show()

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
