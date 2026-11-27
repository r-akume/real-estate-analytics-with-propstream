# Databricks notebook source
# PropStream Distressed Property Analysis
# Step 4: Silver-layer cleaning
# Purpose: Read the Bronze Delta table, clean the data,
# assign correct data types, and prepare it for analysis.

bronze_df = spark.table(
    "workspace.propstream_analysis.bronze_propstream_raw"
)

print("Rows:", bronze_df.count())
print("Columns:", len(bronze_df.columns))

bronze_df.printSchema()

# COMMAND ----------

from pyspark.sql import functions as F

source_columns = [
    column_name
    for column_name in bronze_df.columns
    if column_name not in ["_ingested_at", "_source_file"]
]

row_count = bronze_df.count()

null_counts = (
    bronze_df
    .agg(
        *[
            F.sum(
                F.col(f"`{column_name}`").isNull().cast("int")
            ).alias(column_name)
            for column_name in source_columns
        ]
    )
    .first()
    .asDict()
)

fully_empty_columns = [
    column_name
    for column_name, null_count in null_counts.items()
    if null_count == row_count
]

print("Number of completely empty columns:", len(fully_empty_columns))
print("\nCompletely empty columns:")

for column_name in fully_empty_columns:
    print("-", column_name)

# COMMAND ----------

import re

def to_snake_case(column_name):
    cleaned_name = re.sub(
        r"[^A-Za-z0-9]+",
        "_",
        column_name
    )
    
    return cleaned_name.strip("_").lower()


silver_named_df = bronze_df.drop(
    *fully_empty_columns
)

silver_named_df = silver_named_df.select(
    *[
        F.col(f"`{column_name}`").alias(
            to_snake_case(column_name)
        )
        for column_name in silver_named_df.columns
    ]
)

print(
    "Columns before cleaning:",
    len(bronze_df.columns)
)

print(
    "Columns after removing empty fields:",
    len(silver_named_df.columns)
)

print("\nSilver column names:")

for column_name in silver_named_df.columns:
    print("-", column_name)

# COMMAND ----------

string_columns = [
    field.name
    for field in silver_named_df.schema.fields
    if field.dataType.simpleString() == "string"
]

silver_trimmed_df = silver_named_df.select(
    *[
        (
            F.when(
                F.trim(F.col(column_name)) == "",
                F.lit(None)
            )
            .otherwise(F.trim(F.col(column_name)))
            .alias(column_name)
        )
        if column_name in string_columns
        else F.col(column_name)
        for column_name in silver_named_df.columns
    ]
)

print(
    "String columns trimmed:",
    len(string_columns)
)

print(
    "Rows after trimming:",
    silver_trimmed_df.count()
)

# COMMAND ----------

integer_columns = [
    "bedrooms",
    "building_sqft",
    "lot_size_sqft",
    "effective_year_built",
    "total_open_loans",
    "marketing_lists"
]

decimal_columns = [
    "total_bathrooms",
    "total_assessed_value",
    "last_sale_amount",
    "est_remaining_balance_of_open_loans",
    "est_value",
    "est_loan_to_value",
    "est_equity",
    "mls_amount",
    "lien_amount"
]

date_columns = [
    "last_sale_recording_date",
    "mls_date",
    "date_added_to_list"
]

silver_typed_df = silver_trimmed_df

for column_name in integer_columns:
    silver_typed_df = silver_typed_df.withColumn(
        column_name,
        F.expr(f"try_cast(`{column_name}` AS INT)")
    )

for column_name in decimal_columns:
    silver_typed_df = silver_typed_df.withColumn(
        column_name,
        F.expr(f"try_cast(`{column_name}` AS DOUBLE)")
    )

for column_name in date_columns:
    silver_typed_df = silver_typed_df.withColumn(
        column_name,
        F.expr(
            f"try_to_timestamp(`{column_name}`, 'MM/dd/yyyy')"
        ).cast("date")
    )

silver_typed_df.select(
    "apn",
    "zip",
    "bedrooms",
    "total_bathrooms",
    "building_sqft",
    "last_sale_recording_date",
    "est_value",
    "est_equity",
    "est_loan_to_value"
).printSchema()

display(
    silver_typed_df.select(
        "address",
        "apn",
        "zip",
        "bedrooms",
        "total_bathrooms",
        "last_sale_recording_date",
        "est_value",
        "est_equity",
        "est_loan_to_value"
    ).limit(10)
)

# COMMAND ----------

converted_columns = (
    integer_columns
    + decimal_columns
    + date_columns
)

original_non_null_counts = (
    silver_trimmed_df
    .agg(
        *[
            F.count(F.col(column_name)).alias(column_name)
            for column_name in converted_columns
        ]
    )
    .first()
    .asDict()
)

converted_non_null_counts = (
    silver_typed_df
    .agg(
        *[
            F.count(F.col(column_name)).alias(column_name)
            for column_name in converted_columns
        ]
    )
    .first()
    .asDict()
)

conversion_results = [
    (
        column_name,
        original_non_null_counts[column_name],
        converted_non_null_counts[column_name],
        original_non_null_counts[column_name]
        - converted_non_null_counts[column_name]
    )
    for column_name in converted_columns
]

conversion_check_df = spark.createDataFrame(
    conversion_results,
    [
        "column_name",
        "values_before_conversion",
        "values_after_conversion",
        "values_lost"
    ]
)

display(
    conversion_check_df.orderBy(
        F.desc("values_lost"),
        F.asc("column_name")
    )
)

# COMMAND ----------

categorical_columns = [
    "owner_occupied",
    "property_type",
    "do_not_mail",
    "mls_status",
    "foreclosure_factor",
    "total_condition",
    "interior_condition",
    "exterior_condition",
    "bathroom_condition",
    "kitchen_condition"
]

category_profile_df = None

for column_name in categorical_columns:
    current_profile_df = (
        silver_typed_df
        .groupBy(column_name)
        .count()
        .select(
            F.lit(column_name).alias("column_name"),
            F.col(column_name).cast("string").alias("value"),
            F.col("count")
        )
    )

    if category_profile_df is None:
        category_profile_df = current_profile_df
    else:
        category_profile_df = (
            category_profile_df.unionByName(
                current_profile_df
            )
        )

display(
    category_profile_df.orderBy(
        "column_name",
        F.desc("count")
    )
)

# COMMAND ----------

uppercase_columns = [
    "owner_occupied",
    "do_not_mail",
    "litigator",
    "mls_status",
    "foreclosure_factor",
    "total_condition",
    "interior_condition",
    "exterior_condition",
    "bathroom_condition",
    "kitchen_condition",
    "state",
    "mailing_state"
]

silver_standardized_df = silver_typed_df

for column_name in uppercase_columns:
    silver_standardized_df = (
        silver_standardized_df.withColumn(
            column_name,
            F.upper(F.col(column_name))
        )
    )

silver_standardized_df = (
    silver_standardized_df

    # Treat the two spellings as one MLS status
    .withColumn(
        "mls_status",
        F.when(
            F.col("mls_status") == "CANCELLED",
            "CANCELED"
        ).otherwise(F.col("mls_status"))
    )

    # Both source labels represent single-family properties
    .withColumn(
        "property_type",
        F.when(
            F.upper(F.col("property_type")).contains("SINGLE"),
            "SINGLE FAMILY RESIDENTIAL"
        ).otherwise(F.upper(F.col("property_type")))
    )

    # Standardize geographic capitalization
    .withColumn("city", F.initcap(F.col("city")))
    .withColumn("county", F.initcap(F.col("county")))
    .withColumn(
        "mailing_city",
        F.initcap(F.col("mailing_city"))
    )
)

display(
    silver_standardized_df
    .groupBy("mls_status")
    .count()
    .orderBy(F.desc("count"))
)

display(
    silver_standardized_df
    .groupBy("property_type")
    .count()
    .orderBy(F.desc("count"))
)

# COMMAND ----------

geography_profile_df = (
    silver_standardized_df
    .groupBy(
        "state",
        "county",
        "city",
        "zip"
    )
    .count()
    .orderBy(
        "city",
        "zip"
    )
)

display(geography_profile_df)

# COMMAND ----------

valid_market_condition = (
    (F.col("state") == "OH")
    & (F.col("county") == "Franklin")
    & F.col("zip").rlike(r"^(430|431|432)\d{2}$")
)

silver_geo_df = (
    silver_standardized_df

    .withColumn(
        "is_valid_market",
        valid_market_condition
    )

    .withColumn(
        "market_quality_issue",
        F.when(
            F.col("state") != "OH",
            "STATE OUTSIDE OHIO"
        )
        .when(
            F.col("county") != "Franklin",
            "COUNTY OUTSIDE FRANKLIN"
        )
        .when(
            ~F.col("zip").rlike(r"^(430|431|432)\d{2}$"),
            "ZIP OUTSIDE COLUMBUS AREA"
        )
        .otherwise(None)
    )
)

display(
    silver_geo_df
    .groupBy(
        "is_valid_market",
        "market_quality_issue"
    )
    .count()
    .orderBy("is_valid_market")
)

display(
    silver_geo_df
    .filter(~F.col("is_valid_market"))
    .select(
        "address",
        "city",
        "state",
        "zip",
        "county",
        "apn",
        "market_quality_issue"
    )
    .orderBy("city", "address")
)

# COMMAND ----------

silver_quality_df = (
    silver_geo_df

    .withColumn(
        "is_valid_apn",
        F.col("apn").isNotNull()
        & (F.length(F.col("apn")) > 0)
    )

    .withColumn(
        "is_usable_address",
        F.col("address").isNotNull()
        & F.col("address").rlike(
            r"^[1-9][0-9]*\s+.+"
        )
    )

    .withColumn(
        "has_positive_est_value",
        F.col("est_value").isNotNull()
        & (F.col("est_value") > 0)
    )

    .withColumn(
        "can_receive_direct_mail",
        F.col("do_not_mail") == "NO"
    )

    .withColumn(
        "is_core_record_usable",
        F.col("is_valid_apn")
        & F.col("is_usable_address")
        & F.col("has_positive_est_value")
    )
)

quality_summary_df = silver_quality_df.select(
    F.count("*").alias("total_records"),

    F.sum(
        F.col("is_valid_market").cast("int")
    ).alias("valid_market_records"),

    F.sum(
        F.col("is_valid_apn").cast("int")
    ).alias("valid_apn_records"),

    F.sum(
        F.col("is_usable_address").cast("int")
    ).alias("usable_address_records"),

    F.sum(
        F.col("has_positive_est_value").cast("int")
    ).alias("positive_value_records"),

    F.sum(
        F.col("can_receive_direct_mail").cast("int")
    ).alias("direct_mail_eligible_records"),

    F.sum(
        F.col("is_core_record_usable").cast("int")
    ).alias("core_usable_records")
)

display(quality_summary_df)

# COMMAND ----------

display(
    silver_quality_df
    .filter(~F.col("is_usable_address"))
    .select(
        "address",
        "city",
        "state",
        "zip",
        "county",
        "apn",
        "is_valid_market",
        "is_usable_address"
    )
    .orderBy(
        F.desc("is_valid_market"),
        "city",
        "address"
    )
)

# COMMAND ----------

from pyspark.sql.window import Window

deduplication_window = (
    Window
    .partitionBy("apn")
    .orderBy(F.col("ingested_at").desc())
)

silver_final_df = (
    silver_quality_df

    .withColumn(
        "_apn_row_number",
        F.row_number().over(deduplication_window)
    )

    .filter(
        F.col("_apn_row_number") == 1
    )

    .drop("_apn_row_number")

    .withColumn(
        "_silver_processed_at",
        F.current_timestamp()
    )
)

records_before_deduplication = (
    silver_quality_df.count()
)

records_after_deduplication = (
    silver_final_df.count()
)

print(
    "Records before deduplication:",
    records_before_deduplication
)

print(
    "Records after deduplication:",
    records_after_deduplication
)

print(
    "Duplicate APNs removed:",
    records_before_deduplication
    - records_after_deduplication
)

(
    silver_final_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "workspace.propstream_analysis.silver_properties"
    )
)

print("Silver Delta table created successfully.")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_records,
# MAGIC     COUNT(DISTINCT apn) AS distinct_apns,
# MAGIC     COUNT_IF(is_valid_market) AS valid_market_records,
# MAGIC     COUNT_IF(NOT is_valid_market) AS outside_market_records,
# MAGIC     COUNT_IF(is_core_record_usable) AS core_usable_records,
# MAGIC     COUNT_IF(NOT is_usable_address) AS unusable_address_records,
# MAGIC     COUNT_IF(do_not_mail = 'YES') AS do_not_mail_records
# MAGIC FROM workspace.propstream_analysis.silver_properties;
