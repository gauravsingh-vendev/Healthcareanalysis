# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "b340f2f0-fb9a-4493-9c6e-752b6a23ef55",
# META       "default_lakehouse_name": "lk_patients",
# META       "default_lakehouse_workspace_id": "c72218a8-b7b6-4a42-bc69-202ae2815b10",
# META       "known_lakehouses": [
# META         {
# META           "id": "b340f2f0-fb9a-4493-9c6e-752b6a23ef55"
# META         }
# META       ]
# META     },
# META     "warehouse": {
# META       "default_warehouse": "62a5dc52-cd64-4f6a-9dab-3978cf8ab24b",
# META       "known_warehouses": [
# META         {
# META           "id": "62a5dc52-cd64-4f6a-9dab-3978cf8ab24b",
# META           "type": "Lakewarehouse"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# ### Cell 1 – Imports and processing date

# CELL ********************


from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable
from datetime import datetime
from zoneinfo import ZoneInfo

today = datetime.now(
    ZoneInfo("Asia/Kolkata")
).date().isoformat()

print("Processing date:", today)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 2 – Read both Bronze tables

# CELL ********************


historical_df = spark.table("bronze.patient_records")

incremental_df = (
    spark.table("bronze.incremental_patient")
    .filter(
        F.to_date(F.col("Batch_Date")) == F.lit(today)
    )
)

print("Historical records:", historical_df.count())
print("Today's incremental records:", incremental_df.count())

display(
    incremental_df
    .groupBy("Operation_Type")
    .count()
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 3 – Standardize historical and incremental schemas

# CELL ********************


def standardize_patient_data(df):

    # Standardize all string columns
    for field in df.schema.fields:
        if field.dataType.simpleString() == "string":
            df = df.withColumn(
                field.name,
                F.when(
                    F.trim(F.col(field.name)) == "",
                    None
                ).otherwise(F.trim(F.col(field.name)))
            )

    # Convert date columns safely
    date_columns = [
        "Birthdate",
        "Admission_Date",
        "Discharge_Date",
        "Batch_Date",
        "LastModifiedDate",
        "Ingestion_Date"
    ]

    for column_name in date_columns:
        df = df.withColumn(
            column_name,
            F.expr(
                f"try_cast(`{column_name}` AS DATE)"
            )
        )

    # Standardize numeric columns
    numeric_columns = [
        "Insurance_Coverage",
        "Healthcare_Expenses"
    ]

    for column_name in numeric_columns:
        df = df.withColumn(
            column_name,
            F.expr(
                f"try_cast(`{column_name}` AS DOUBLE)"
            )
        )

    # Preserve ZIP as string
    df = df.withColumn(
        "ZIP",
        F.col("ZIP").cast("string")
    )

    # Standardize operation type
    df = df.withColumn(
        "Operation_Type",
        F.upper(F.col("Operation_Type"))
    )

    return df


historical_clean = standardize_patient_data(historical_df)

incremental_clean = standardize_patient_data(incremental_df)

print("Historical standardized:", historical_clean.count())
print("Incremental standardized:", incremental_clean.count())

historical_clean.printSchema()
incremental_clean.printSchema()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 4 – Identify duplicate records

# CELL ********************


from pyspark.sql import functions as F
from pyspark.sql.window import Window

# --------------------------------------------------
# 1. Separate intentional duplicate test records
# --------------------------------------------------

explicit_duplicates = incremental_clean.filter(
    F.col("Operation_Type") == "DUPLICATE"
)

incremental_candidates = incremental_clean.filter(
    F.col("Operation_Type") != "DUPLICATE"
)

# --------------------------------------------------
# 2. Identify duplicate business keys
# --------------------------------------------------

duplicate_window = (
    Window
    .partitionBy("Patient_ID", "Encounter_ID")
    .orderBy(
        F.col("LastModifiedDate").desc_nulls_last(),
        F.col("Ingestion_Date").desc_nulls_last(),
        F.col("Source_Record_ID").desc_nulls_last()
    )
)

incremental_ranked = incremental_candidates.withColumn(
    "duplicate_rank",
    F.row_number().over(duplicate_window)
)

duplicate_key_records = incremental_ranked.filter(
    F.col("duplicate_rank") > 1
)

incremental_deduplicated = (
    incremental_ranked
    .filter(F.col("duplicate_rank") == 1)
    .drop("duplicate_rank")
)

# --------------------------------------------------
# 3. Combine duplicate records for audit
# --------------------------------------------------

duplicates_df = (
    explicit_duplicates
    .unionByName(
        duplicate_key_records.drop("duplicate_rank"),
        allowMissingColumns=True
    )
)

duplicates_removed = duplicates_df.count()

print("Explicit duplicate records:", explicit_duplicates.count())
print("Repeated business-key records:", duplicate_key_records.count())
print("Total duplicates removed:", duplicates_removed)

print("Incremental records after deduplication:",
      incremental_deduplicated.count())

display(
    duplicates_df.groupBy("Operation_Type").count()
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 5 – Validate mandatory fields and data quality

# CELL ********************


# --------------------------------------------------
# 1. Create validation conditions
# --------------------------------------------------

validated_df = incremental_deduplicated.withColumn(
    "Rejection_Reason",
    F.concat_ws(
        ", ",
        F.when(
            F.col("Patient_ID").isNull(),
            F.lit("MISSING_PATIENT_ID")
        ),
        F.when(
            F.col("Encounter_ID").isNull(),
            F.lit("MISSING_ENCOUNTER_ID")
        ),
        F.when(
            F.col("Birthdate").isNull(),
            F.lit("INVALID_OR_MISSING_BIRTHDATE")
        ),
        F.when(
            F.col("Admission_Date").isNull(),
            F.lit("INVALID_OR_MISSING_ADMISSION_DATE")
        ),
        F.when(
            F.col("Discharge_Date").isNotNull() &
            F.col("Discharge_Date").cast("date").isNull(),
            F.lit("INVALID_DISCHARGE_DATE")
        ),
        F.when(
            F.col("Healthcare_Expenses") < 0,
            F.lit("NEGATIVE_HEALTHCARE_EXPENSES")
        )
    )
)

# --------------------------------------------------
# 2. Separate valid and rejected records
# --------------------------------------------------

rejected_df = validated_df.filter(
    F.col("Rejection_Reason") != ""
)

valid_incremental_df = (
    validated_df
    .filter(F.col("Rejection_Reason") == "")
    .drop("Rejection_Reason")
)

rejected_records = rejected_df.count()
valid_records = valid_incremental_df.count()

print("Rejected records:", rejected_records)
print("Valid records:", valid_records)

display(
    rejected_df.groupBy("Rejection_Reason").count()
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 6 – Process historical and incremental records

# CELL ********************


# --------------------------------------------------
# CELL 6: Separate INSERT and UPDATE records
# --------------------------------------------------

insert_df = valid_incremental_df.filter(
    F.col("Operation_Type") == "INSERT"
)

update_df = valid_incremental_df.filter(
    F.col("Operation_Type") == "UPDATE"
)

print("Valid INSERT records:", insert_df.count())
print("Valid UPDATE records:", update_df.count())

print("Historical records:", historical_clean.count())

# Check whether UPDATE keys exist in historical data
historical_keys = historical_clean.select(
    "Patient_ID",
    "Encounter_ID"
).dropDuplicates()

update_key_check = update_df.join(
    historical_keys,
    ["Patient_ID", "Encounter_ID"],
    "left"
).withColumn(
    "Update_Status",
    F.when(
        historical_keys["Patient_ID"].isNotNull(),
        "EXISTING_RECORD"
    ).otherwise("KEY_NOT_FOUND")
)

display(
    update_key_check.groupBy("Update_Status").count()
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 7 – Verify INSERT and UPDATE keys

# CELL ********************


# Create a unique list of historical business keys
historical_keys = (
    historical_clean
    .select("Patient_ID", "Encounter_ID")
    .dropDuplicates()
    .withColumn("historical_match", F.lit(1))
)

# Check UPDATE records
update_key_check = (
    update_df
    .join(historical_keys, ["Patient_ID", "Encounter_ID"], "left")
    .withColumn(
        "Update_Status",
        F.when(
            F.col("historical_match").isNotNull(),
            "EXISTING_RECORD"
        ).otherwise("KEY_NOT_FOUND")
    )
)

print("UPDATE key verification:")
display(update_key_check.groupBy("Update_Status").count())

# Check INSERT records
insert_key_check = (
    insert_df
    .join(historical_keys, ["Patient_ID", "Encounter_ID"], "left")
    .withColumn(
        "Insert_Status",
        F.when(
            F.col("historical_match").isNotNull(),
            "ALREADY_EXISTS"
        ).otherwise("NEW_RECORD")
    )
)

print("INSERT key verification:")
display(insert_key_check.groupBy("Insert_Status").count())


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 8– Validate historical data

# CELL ********************


historical_validated = historical_clean.withColumn(
    "Rejection_Reason",
    F.concat_ws(
        ", ",
        F.when(
            F.col("Patient_ID").isNull(),
            F.lit("MISSING_PATIENT_ID")
        ),
        F.when(
            F.col("Encounter_ID").isNull(),
            F.lit("MISSING_ENCOUNTER_ID")
        ),
        F.when(
            F.col("Birthdate").isNull(),
            F.lit("INVALID_OR_MISSING_BIRTHDATE")
        ),
        F.when(
            F.col("Admission_Date").isNull(),
            F.lit("INVALID_OR_MISSING_ADMISSION_DATE")
        ),
        F.when(
            F.col("Discharge_Date").isNotNull() &
            F.col("Discharge_Date").cast("date").isNull(),
            F.lit("INVALID_DISCHARGE_DATE")
        ),
        F.when(
            F.col("Healthcare_Expenses") < 0,
            F.lit("NEGATIVE_HEALTHCARE_EXPENSES")
        )
    )
)

historical_rejected = historical_validated.filter(
    F.col("Rejection_Reason") != ""
)

historical_valid = (
    historical_validated
    .filter(F.col("Rejection_Reason") == "")
    .drop("Rejection_Reason")
)

print("Historical source records:", historical_clean.count())
print("Historical rejected records:", historical_rejected.count())
print("Historical valid records:", historical_valid.count())


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 9– Prepare the initial Silver dataset

# CELL ********************


# Mark historical records with lower priority
historical_base = historical_valid.withColumn(
    "Record_Priority", F.lit(1)
)

# Mark new INSERT records
incremental_inserts = insert_df.withColumn(
    "Record_Priority", F.lit(2)
)

# Mark UPDATE records with higher priority
incremental_updates = update_df.withColumn(
    "Record_Priority", F.lit(3)
)

# Combine all valid records
combined_df = (
    historical_base
    .unionByName(incremental_inserts, allowMissingColumns=True)
    .unionByName(incremental_updates, allowMissingColumns=True)
)

# Keep the latest version of each encounter
final_window = (
    Window
    .partitionBy("Patient_ID", "Encounter_ID")
    .orderBy(
        F.col("Record_Priority").desc(),
        F.col("LastModifiedDate").desc_nulls_last(),
        F.col("Ingestion_Date").desc_nulls_last(),
        F.col("Source_Record_ID").desc_nulls_last()
    )
)

final_current_df = (
    combined_df
    .withColumn("record_rank", F.row_number().over(final_window))
    .filter(F.col("record_rank") == 1)
    .drop("record_rank", "Record_Priority")
)

print("Historical valid records:", historical_valid.count())
print("Valid INSERT records:", insert_df.count())
print("Valid UPDATE records:", update_df.count())
print("Final current-state records:", final_current_df.count())


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 10 – Calculate sensitive-data classification

# CELL ********************


sensitive_columns = {
    "PII": [
        "First_Name", "Last_Name", "Birthdate",
        "Address", "City", "State", "ZIP", "Phone"
    ],
    "PHI": [
        "Condition", "Diagnosis", "Medication", "Test_Result"
    ],
    "Financial": [
        "Healthcare_Expenses",
        "Insurance_Provider", "Insurance_Coverage"
    ],
    "Identifiers": [
        "SSN", "Drivers", "Passport"
    ]
}

# Count populated sensitive field values by category
sensitive_counts = {}

for category, columns in sensitive_columns.items():
    total = sum(
        valid_incremental_df
        .filter(F.col(column).isNotNull())
        .count()
        for column in columns
    )

    sensitive_counts[category] = total

# Unclassified = records with no populated sensitive fields
all_sensitive_columns = [
    column
    for columns in sensitive_columns.values()
    for column in columns
]

unclassified_condition = None

for column in all_sensitive_columns:
    condition = F.col(column).isNotNull()

    unclassified_condition = (
        condition if unclassified_condition is None
        else unclassified_condition | condition
    )

unclassified_count = valid_incremental_df.filter(
    ~unclassified_condition
).count()

sensitive_counts["Unclassified"] = unclassified_count

classification_report = spark.createDataFrame(
    [(category, count)
     for category, count in sensitive_counts.items()],
    ["Category", "Records"]
)

display(classification_report)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 11 – Create and save Silver tables

# CELL ********************


sensitive_columns = {
    "PII": [
        "First_Name", "Last_Name", "Birthdate",
        "Address", "City", "State", "ZIP", "Phone"
    ],
    "PHI": [
        "Condition", "Diagnosis", "Medication", "Test_Result"
    ],
    "Financial": [
        "Healthcare_Expenses",
        "Insurance_Provider", "Insurance_Coverage"
    ],
    "Identifiers": [
        "SSN", "Drivers", "Passport"
    ]
}

# Count populated sensitive field values by category
sensitive_counts = {}

for category, columns in sensitive_columns.items():
    total = sum(
        valid_incremental_df
        .filter(F.col(column).isNotNull())
        .count()
        for column in columns
    )

    sensitive_counts[category] = total

# Unclassified = records with no populated sensitive fields
all_sensitive_columns = [
    column
    for columns in sensitive_columns.values()
    for column in columns
]

unclassified_condition = None

for column in all_sensitive_columns:
    condition = F.col(column).isNotNull()

    unclassified_condition = (
        condition if unclassified_condition is None
        else unclassified_condition | condition
    )

unclassified_count = valid_incremental_df.filter(
    ~unclassified_condition
).count()

sensitive_counts["Unclassified"] = unclassified_count

classification_report = spark.createDataFrame(
    [(category, count)
     for category, count in sensitive_counts.items()],
    ["Category", "Records"]
)

display(classification_report)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 12 – Send all metrics to Microsoft Teams

# CELL ********************

source_records = incremental_clean.count()


teams_message = f"""
<b>🏥 FABRIC | DAILY PATIENT DATA REPORT</b>
<br><br>
<b>🟢 OVERALL STATUS: SUCCESS</b>
<br>
Pipeline: Daily_Patient_Ingestion
<br>
Date: {today}
<br><br>

<hr>
<b>📥 1. SOURCE PROCESSING SUMMARY</b>
<br><br>

📊 Source Records: <b>{source_records:,}</b>
<br>
🔁 Duplicates Removed: <b>{duplicates_removed:,}</b>
<br>
✅ Valid Records: <b>{valid_records:,}</b>
<br>
❌ Rejected Records: <b>{rejected_records:,}</b>
<br><br>

<hr>
<b>🔐 2. SENSITIVE DATA CLASSIFICATION</b>
<br><br>

👤 PII Values: <b>{sensitive_counts['PII']:,}</b>
<br>
🏥 PHI Values: <b>{sensitive_counts['PHI']:,}</b>
<br>
💰 Financial Values: <b>{sensitive_counts['Financial']:,}</b>
<br>
🪪 Identifier Values: <b>{sensitive_counts['Identifiers']:,}</b>
<br>
⚪ Unclassified Records: <b>{sensitive_counts['Unclassified']:,}</b>
<br><br>

<hr>
<b>📋 3. DATA RECONCILIATION</b>
<br><br>

Source: {source_records:,}
<br>
Duplicates: {duplicates_removed:,}
<br>
Valid: {valid_records:,}
<br>
Rejected: {rejected_records:,}
<br><br>

<hr>
<b>✅ Daily patient data processing completed.</b>
<br>
<i>Automated report | Microsoft Fabric</i>
"""

print(teams_message)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


notebookutils.notebook.exit(teams_message)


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
