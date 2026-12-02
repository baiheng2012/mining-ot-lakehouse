# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Silver: tag mapping, standardization and data-quality rules
# MAGIC Reuses the transformation functions from the repository, so the local and cloud pipelines run the SAME code.

# COMMAND ----------

import os
import sys

import yaml
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace", "Unity Catalog catalog")
dbutils.widgets.text("schema", "ot_lakehouse", "Schema")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
base = f"/Volumes/{catalog}/{schema}/landing"
fq = lambda name: f"`{catalog}`.`{schema}`.{name}"

# 这个 notebook 位于 <repo>/databricks/ 下,仓库根目录是它的上一级;加入 sys.path 后即可 import src 包
REPO_ROOT = os.path.dirname(os.getcwd())
sys.path.insert(0, REPO_ROOT)
assert os.path.exists(f"{REPO_ROOT}/config/assets.yaml"), f"Repo root not found: {REPO_ROOT}"

from src.pipelines.build_reference import ASSET_SCHEMA, TAG_MAP_SCHEMA, build_asset_rows, build_tag_map_rows
from src.pipelines.silver_telemetry import apply_dq_rules, deduplicate, finalize_columns, standardize_values

with open(f"{REPO_ROOT}/config/assets.yaml", "r", encoding="utf-8") as f:
    cfg = yaml.safe_load(f)
with open(f"{REPO_ROOT}/config/dq_rules.yaml", "r", encoding="utf-8") as f:
    rules = yaml.safe_load(f)

# COMMAND ----------

# MAGIC %md ## Reference tables (asset hierarchy and tag mapping)

# COMMAND ----------

catalog_rows = [r.asDict() for r in
                spark.read.option("header", True).csv(f"{base}/reference/source_tag_catalog.csv").collect()]
tag_rows = build_tag_map_rows(cfg, catalog_rows, rules["valid_ranges"])      # raises if any tag cannot be mapped
assert len(tag_rows) == len(catalog_rows), "Mapping coverage is not 100%"

(spark.createDataFrame(build_asset_rows(cfg), ASSET_SCHEMA).write.mode("overwrite")
      .option("overwriteSchema", "true").saveAsTable(fq("silver_ref_asset")))
(spark.createDataFrame(tag_rows, TAG_MAP_SCHEMA).write.mode("overwrite")
      .option("overwriteSchema", "true").saveAsTable(fq("silver_ref_tag_map")))
print("tags mapped:", len(tag_rows))

# COMMAND ----------

# MAGIC %md ## Silver telemetry

# COMMAND ----------

bronze = (spark.table(fq("bronze_telemetry"))
          .withColumnRenamed("site", "site_code").withColumnRenamed("value", "value_raw")
          .withColumnRenamed("quality", "quality_raw").withColumnRenamed("_ingested_at", "_bronze_ingested_at"))

joined = bronze.join(F.broadcast(spark.table(fq("silver_ref_tag_map"))), on=["site_code", "raw_tag_name"], how="left")
mapped = joined.filter(F.col("tag_uid").isNotNull())
unmapped_rows = joined.filter(F.col("tag_uid").isNull()).count()

df = deduplicate(mapped)
df = standardize_values(df, rules["global"]["sentinel_values"])
df = apply_dq_rules(df, rules)
df = finalize_columns(df, rules["global"]["late_arrival_threshold_sec"])

df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(fq("silver_telemetry"))

# COMMAND ----------

# MAGIC %md ## Reconciliation with the local pipeline

# COMMAND ----------

# 本地运行(seed 42, 14 天, 10 秒间隔)的结果,来自本地 evaluate_dq 的输出
EXPECTED_BY_SITE = {
    "SUD": dict(rows=3130570, good=3113456, stuck=0,    spike=1563, out_of_range=1231),
    "THO": dict(rows=2529708, good=2513907, stuck=2018, spike=1181, out_of_range=939),
    "VBY": dict(rows=2650859, good=2633791, stuck=2508, spike=1325, out_of_range=1050),
}
silver = spark.table(fq("silver_telemetry"))
actual = {r["site_code"]: r.asDict() for r in silver.groupBy("site_code").agg(
    F.count("*").alias("rows"),
    F.sum(F.when(F.col("dq_status") == "GOOD", 1).otherwise(0)).alias("good"),
    F.sum(F.col("is_stuck").cast("int")).alias("stuck"),
    F.sum(F.col("is_spike").cast("int")).alias("spike"),
    F.sum(F.col("is_out_of_range").cast("int")).alias("out_of_range")).collect()}

total = sum(v["rows"] for v in actual.values())
print(f"unmapped rows = {unmapped_rows} | silver rows = {total:,} (local: 8,311,137)")
mismatches = []
for site, expected in EXPECTED_BY_SITE.items():
    for metric, value in expected.items():
        if actual[site][metric] != value:
            mismatches.append((site, metric, actual[site][metric], value))
print("mismatches (site, metric, cloud, local):", mismatches if mismatches else "none")
