# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Gold (lite) and checks
# MAGIC Two Gold tables are enough to drive a dashboard. The full star schema and the digital twin stay in the local pipeline.

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace", "Unity Catalog catalog")
dbutils.widgets.text("schema", "ot_lakehouse", "Schema")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
fq = lambda name: f"`{catalog}`.`{schema}`.{name}"
silver = spark.table(fq("silver_telemetry"))

# COMMAND ----------

# Gold: tag x hour(注意: 无服务器计算不支持 cache()/persist(),这里直接写表)
gold_tag_hourly = (silver
                   .withColumn("hour_start_utc", F.date_trunc("hour", "event_ts"))
                   .groupBy("tag_uid", "site_code", "equipment_uid", "tag_name", "hour_start_utc")
                   .agg(F.count("*").alias("sample_count"),
                        F.count("value_clean").alias("valid_count"),
                        F.round(F.avg("value_clean"), 4).alias("avg_value"),
                        F.round(F.max("value_clean"), 4).alias("max_value")))
gold_tag_hourly.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(fq("gold_tag_hourly"))


def flag_sum(column: str, alias: str):
    """Sum of a boolean flag column, as an integer."""
    return F.sum(F.col(column).cast("int")).alias(alias)


# Gold: tag x day 数据质量汇总,理论每天 86400 / 10 = 8640 行
gold_dq_daily = (silver.groupBy("event_date", "site_code", "equipment_uid", "tag_name")
                 .agg(F.count("*").alias("row_count"),
                      flag_sum("is_bad_quality", "bad_quality_rows"), flag_sum("is_out_of_range", "out_of_range_rows"),
                      flag_sum("is_spike", "spike_rows"), flag_sum("is_stuck", "stuck_rows"),
                      flag_sum("is_questionable", "questionable_rows"), flag_sum("is_late_arrival", "late_arrival_rows"),
                      F.sum(F.when(F.col("dq_status") == "GOOD", 1).otherwise(0)).alias("good_rows"))
                 .withColumn("expected_rows", F.lit(8640))
                 .withColumn("completeness_pct", F.round(100.0 * F.col("row_count") / F.col("expected_rows"), 2))
                 .withColumn("usable_pct", F.round(100.0 * F.col("good_rows") / F.col("expected_rows"), 2)))
gold_dq_daily.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(fq("gold_dq_daily"))

# COMMAND ----------

# 与本地对账: fact_tag_hourly 23,184 行, fact_dq_daily 966 行, 各站点平均完整性 99.54 / 99.59 / 99.61
print("gold_tag_hourly rows:", spark.table(fq("gold_tag_hourly")).count(), "(local: 23,184)")
print("gold_dq_daily rows  :", spark.table(fq("gold_dq_daily")).count(), "(local: 966)")
display(spark.table(fq("gold_dq_daily")).groupBy("site_code")
        .agg(F.round(F.avg("completeness_pct"), 2).alias("avg_completeness_pct")).orderBy("site_code"))

# COMMAND ----------

# 示例查询: 轴承温度小时均值,可直接用作仪表盘的数据集(SUD-FAN01 在 1 月 10 日附近失效)
display(spark.sql(f"""
    SELECT hour_start_utc, avg_value AS bearing_temp_degc
    FROM {fq('gold_tag_hourly')}
    WHERE tag_uid = 'SUD-FAN01.BEARING_TEMP'
    ORDER BY hour_start_utc"""))
