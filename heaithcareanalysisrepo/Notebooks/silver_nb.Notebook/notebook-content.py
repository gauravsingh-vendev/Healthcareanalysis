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

from pyspark.sql import functions as F

# Read the isolated test dataset
bronze_df = spark.read.parquet("Files/healthcare_full_test")

# Remove duplicate visits
silver_df = bronze_df.dropDuplicates(
    ["patient_id", "visit_id"]
)

print("Bronze rows:", bronze_df.count())
print("Silver rows:", silver_df.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

duplicate_keys = (
    silver_df
    .groupBy("patient_id", "visit_id")
    .count()
    .filter(F.col("count") > 1)
)

print("Remaining duplicate key combinations:", duplicate_keys.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

# Trim whitespace from all string columns
string_columns = [
    field.name
    for field in silver_df.schema.fields
    if field.dataType.simpleString() == "string"
]

for col_name in string_columns:
    silver_df = silver_df.withColumn(
        col_name,
        F.trim(F.col(col_name))
    )

print("String columns trimmed successfully")
silver_df.show(5, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

silver_df = (
    silver_df
    .withColumn(
        "phone_number",
        F.when(
            F.trim(F.col("phone_number")) == "",
            F.lit(None).cast("string")
        ).otherwise(F.col("phone_number"))
    )
    .withColumn(
        "insurance_provider",
        F.when(
            F.trim(F.col("insurance_provider")) == "",
            F.lit(None).cast("string")
        ).otherwise(F.col("insurance_provider"))
    )
)

print("Missing-value cleaning completed")
print("Rows preserved:", silver_df.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

# Remove common formatting characters to validate the digits
phone_digits = F.regexp_replace(
    F.col("phone_number"),
    r"[\s\-()]",
    ""
)

invalid_phones = silver_df.filter(
    F.col("phone_number").isNotNull()
    & ~phone_digits.rlike(r"^\d{10}$")
)

print("Invalid phone number count:", invalid_phones.count())

invalid_phones.select(
    "patient_id",
    "visit_id",
    "phone_number"
).show(20, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

phone_digits = F.regexp_replace(
    F.col("phone_number"),
    r"[\s\-()]",
    ""
)

silver_df = silver_df.withColumn(
    "phone_number",
    F.when(
        F.col("phone_number").isNull(),
        F.lit(None).cast("string")
    ).when(
        phone_digits.rlike(r"^\d{10}$"),
        phone_digits
    ).otherwise(
        F.lit(None).cast("string")
    )
)

print("Rows after phone cleaning:", silver_df.count())

silver_df.select(
    "patient_id",
    "visit_id",
    "phone_number"
).show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

silver_df.select(
    F.count("*").alias("total_rows"),
    F.sum(
        F.when(F.col("billing_amount").isNull(), 1).otherwise(0)
    ).alias("null_billing_amounts"),
    F.sum(
        F.when(F.col("billing_amount") < 0, 1).otherwise(0)
    ).alias("negative_billing_amounts"),
    F.min("billing_amount").alias("minimum_billing"),
    F.max("billing_amount").alias("maximum_billing"),
    F.round(F.avg("billing_amount"), 2).alias("average_billing")
).show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

invalid_dates = silver_df.filter(
    F.col("admission_date").isNull()
    | F.col("discharge_date").isNull()
    | (F.col("discharge_date") < F.col("admission_date"))
)

print("Invalid date records:", invalid_dates.count())

invalid_dates.select(
    "patient_id",
    "visit_id",
    "admission_date",
    "discharge_date"
).show(20, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# standardize insurance
silver_df = silver_df.fillna(
    {"insurance_provider": "Unknown"}
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("silver_healthcare_visits")

print("Silver table overwritten with the cleaned schema")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
