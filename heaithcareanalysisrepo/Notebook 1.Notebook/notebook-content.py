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

file_name = '2016Mar.csv'
processed_date = '2026-10-15'


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%pyspark
# MAGIC abfss_path = 'abfss://healthcare_analysis@onelake.dfs.fabric.microsoft.com/demoAK.Lakehouse/Files/raw'

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

full_path = f'{abfss_path}/{file_name}'
print(full_path)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.read.csv(path=full_path,header=True)
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import lit
if df.count()>1:
    print ("new data found")
    df_new = df.withColumn('ProcessingDate',lit(processed_date))
    df_new.write.format('csv').option("header","true").mode("append").partitionBy("ProcessingDate").save('abfss://healthcare_analysis@onelake.dfs.fabric.microsoft.com/demoAK.Lakehouse/Files/landing')
    print ("new file uploaded in landing")
else:
    print("File contain no data")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(df_new)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
