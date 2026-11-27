# Databricks notebook source
# PropStream Distressed Property Analysis
# Step 3: Bronze-layer ingestion
# Purpose: Load the raw PropStream CSV and preserve it as a Delta table.

# COMMAND ----------

raw_directory = "/Volumes/workspace/default/propstream_project_files/raw/"

display(dbutils.fs.ls(raw_directory))

# COMMAND ----------

raw_file = (
    "/Volumes/workspace/default/propstream_project_files/raw/"
    "propStream_franklin_absentee_082926_raw.csv"
)

bronze_raw_df = (
    spark.read
         .option("header", "true")
         .option("inferSchema", "false")
         .option("mode", "PERMISSIVE")
         .csv(raw_file)
)

print("Rows:", bronze_raw_df.count())
print("Columns:", len(bronze_raw_df.columns))

display(bronze_raw_df.limit(5))

# COMMAND ----------

spark.sql("""
    CREATE SCHEMA IF NOT EXISTS workspace.propstream_analysis
""")

print("Schema workspace.propstream_analysis is ready.")

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit

bronze_df = (
    bronze_raw_df
    .withColumn("_ingested_at", current_timestamp())
    .withColumn("_source_file", lit(raw_file))
)

(
    bronze_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .option("delta.columnMapping.mode", "name")
    .saveAsTable(
        "workspace.propstream_analysis.bronze_propstream_raw"
    )
)

print("Bronze Delta table created successfully.")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_rows,
# MAGIC     COUNT(DISTINCT APN) AS distinct_apns,
# MAGIC     COUNT(*) - COUNT(DISTINCT APN) AS duplicate_apns,
# MAGIC     MIN(_ingested_at) AS ingestion_timestamp
# MAGIC FROM workspace.propstream_analysis.bronze_propstream_raw;
