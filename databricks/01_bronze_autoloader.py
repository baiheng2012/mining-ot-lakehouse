# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Bronze: Auto Loader ingestion
# MAGIC Same principle as the local pipeline: raw data is kept as delivered, plus lineage columns.
# MAGIC `availableNow` is the only trigger serverless compute supports, and the checkpoint makes re-runs idempotent.

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace", "Unity Catalog catalog")
dbutils.widgets.text("schema", "ot_lakehouse", "Schema")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
base = f"/Volumes/{catalog}/{schema}/landing"
fq = lambda name: f"`{catalog}`.`{schema}`.{name}"   # fully qualified table name

# COMMAND ----------

stream = (spark.readStream.format("cloudFiles")
          .option("cloudFiles.format", "parquet")
          .option("cloudFiles.schemaLocation", f"{base}/_checkpoints/bronze_schema")
          .option("cloudFiles.partitionColumns", "site,date")   # Hive-style folders site=.../date=...
          .load(f"{base}/raw"))

bronze_df = (stream
             .select("*", F.col("_metadata.file_path").alias("_source_file"))   # lineage: source file
             .withColumn("_ingested_at", F.current_timestamp())                 # lineage: ingestion time
             .withColumn("event_date", F.to_date("date"))
             .drop("date"))

query = (bronze_df.writeStream
         .option("checkpointLocation", f"{base}/_checkpoints/bronze_telemetry")
         .trigger(availableNow=True)
         .toTable(fq("bronze_telemetry")))
query.awaitTermination()

# COMMAND ----------

# 行数核对: 本地 Bronze 为 8,319,487 行(Auto Loader 会多一列 _rescued_data,这是正常的)
rows = spark.table(fq("bronze_telemetry")).count()
print(f"bronze rows = {rows:,} (local run: 8,319,487)")
assert rows == 8319487, "Bronze row count differs from the local run"
