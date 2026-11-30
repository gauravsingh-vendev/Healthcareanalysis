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

hospital_df = spark.read.table(
    "Bronze.Hospital_General_Information"
)

display(hospital_df.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 2 — Inspect the schema

# CELL ********************

hospital_df.printSchema()

print("Total rows:", hospital_df.count())
print("Total columns:", len(hospital_df.columns))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 3 — Clean Hospital General Information

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.types import StringType

silver_hospital_df = hospital_df

# Trim spaces and convert empty strings to NULL
for field in silver_hospital_df.schema.fields:
    if isinstance(field.dataType, StringType):
        col_name = field.name
        silver_hospital_df = silver_hospital_df.withColumn(
            col_name,
            F.when(
                F.trim(F.col(col_name)) == "",
                F.lit(None)
            ).otherwise(F.trim(F.col(col_name)))
        )

# Remove exact duplicate rows
silver_hospital_df = silver_hospital_df.dropDuplicates()

print("Bronze row count:", hospital_df.count())
print("Silver row count after cleaning:", silver_hospital_df.count())

display(silver_hospital_df.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 4 — Convert numeric columns safely

# CELL ********************

from pyspark.sql import functions as F

numeric_columns = [
    "Hospital_overall_rating",
    "MORT_Group_Measure_Count",
    "Count_of_Facility_MORT_Measures",
    "Count_of_MORT_Measures_Better",
    "Count_of_MORT_Measures_No_Different",
    "Count_of_MORT_Measures_Worse",
    "Safety_Group_Measure_Count",
    "Count_of_Facility_Safety_Measures",
    "Count_of_Safety_Measures_Better",
    "Count_of_Safety_Measures_No_Different",
    "Count_of_Safety_Measures_Worse",
    "READM_Group_Measure_Count",
    "Count_of_Facility_READM_Measures",
    "Count_of_READM_Measures_Better",
    "Count_of_READM_Measures_No_Different",
    "Count_of_READM_Measures_Worse",
    "Pt_Exp_Group_Measure_Count",
    "Count_of_Facility_Pt_Exp_Measures",
    "TE_Group_Measure_Count",
    "Count_of_Facility_TE_Measures"
]

for col_name in numeric_columns:
    if col_name in silver_hospital_df.columns:
        silver_hospital_df = silver_hospital_df.withColumn(
            col_name,
            F.expr(f"try_cast(`{col_name}` AS INT)")
        )

print("Schema after type conversion:")
silver_hospital_df.printSchema()

display(silver_hospital_df.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 5 — Write the Silver table

# CELL ********************

silver_hospital_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("Silver.Hospital_General_Information")

print("Silver hospital table saved successfully.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 6 — Verify the result

# CELL ********************

saved_hospital_df = spark.read.table(
    "Silver.Hospital_General_Information"
)

print("Silver row count:", saved_hospital_df.count())
saved_hospital_df.printSchema()

display(saved_hospital_df.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
