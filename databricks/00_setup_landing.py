# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Setup: schema, volume and landing data
# MAGIC Creates the schema and a Unity Catalog volume, then unpacks `landing_bundle.zip`
# MAGIC (uploaded by hand to the volume) into `raw/` and `reference/`.

# COMMAND ----------

import os
import zipfile

dbutils.widgets.text("catalog", "workspace", "Unity Catalog catalog")
dbutils.widgets.text("schema", "ot_lakehouse", "Schema")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

# 创建 schema 和 volume(volume 用来存放文件,Delta 表则由 Unity Catalog 管理)
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`{schema}`.landing")
base = f"/Volumes/{catalog}/{schema}/landing"
print("Landing path:", base)

# COMMAND ----------

# 解压手工上传的数据包
bundle = f"{base}/landing_bundle.zip"
if not os.path.exists(bundle):
    raise FileNotFoundError(f"Upload landing_bundle.zip to {base} first (Catalog > volume > Upload to this volume).")

with zipfile.ZipFile(bundle) as archive:
    archive.extractall(base)

n_parquet = sum(len([f for f in files if f.endswith(".parquet")]) for _, _, files in os.walk(f"{base}/raw"))
print("Parquet files extracted:", n_parquet)                       # expect about 224
print("Reference file present:", os.path.exists(f"{base}/reference/source_tag_catalog.csv"))
