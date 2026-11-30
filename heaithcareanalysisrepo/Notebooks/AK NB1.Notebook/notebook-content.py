# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "d128f5a6-1cb0-45df-b761-c16ef7a0b915",
# META       "default_lakehouse_name": "demoAK",
# META       "default_lakehouse_workspace_id": "c72218a8-b7b6-4a42-bc69-202ae2815b10",
# META       "known_lakehouses": [
# META         {
# META           "id": "d128f5a6-1cb0-45df-b761-c16ef7a0b915"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

df = spark.read.table("demoAK.dbo.`bookings`")
df.show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

df = df.withColumn(
    "day_stay", 
    F.datediff(F.col("check_out"), F.col("check_in"))
)

df.show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

# 1. Add the new column
df = df.withColumn(
    "day_stay", 
    F.datediff(F.col("check_out"), F.col("check_in"))
)

# 2. Save the DataFrame as a new Delta table named 'silverbooking'
df.write.format("delta").mode("overwrite").saveAsTable("silverbooking")

print("Table 'silverbooking' saved successfully!")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.sql("SELECT * FROM demoAK.dbo.silverbooking LIMIT 1000")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.sql("select * from demoAK.dbo.silverbooking order by day_stay DESC")
df.show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
