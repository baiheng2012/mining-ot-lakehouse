"""
Bronze 数据画像(Data Profiling): 摸清原始数据里有哪些质量问题。
这些发现直接决定第 3 步 Silver 层需要写哪些清洗和校验规则。

用法:
  uv run python -m src.pipelines.check_bronze
"""
from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src import settings
from src.common.spark_session import get_spark


def main() -> None:
    spark = get_spark("bronze-check")
    path = str(settings.BRONZE_TELEMETRY_PATH)
    df = spark.read.format("delta").load(path)

    print("\n== 1. Overview ==")
    df.agg(
        F.count("*").alias("total_rows"),
        F.countDistinct("raw_tag_name").alias("distinct_tags"),
        F.min("event_ts").alias("min_event_ts"),
        F.max("event_ts").alias("max_event_ts"),
    ).show(truncate=False)

    print("== 2. Rows by site ==")
    df.groupBy("site").count().orderBy("site").show()

    print("== 3. Quality flag distribution ==")
    df.groupBy("site", "quality").count().orderBy("site", "quality").show()

    print("== 4. Data problems by site ==")
    # late_arrival_rows: 摄入时间比事件时间晚超过 60 秒的行(迟到、乱序的来源)
    df.groupBy("site").agg(
        F.sum(F.when(F.col("value").isNull() | F.isnan("value"), 1).otherwise(0)).alias("null_or_nan_values"),
        F.sum(F.when(F.col("value") == -9999.0, 1).otherwise(0)).alias("sentinel_values"),
        F.sum(F.when(F.col("ingest_ts").cast("double") - F.col("event_ts").cast("double") > 60, 1)
              .otherwise(0)).alias("late_arrival_rows"),
    ).orderBy("site").show()

    print("== 5. Duplicate rows (same tag + same event_ts) ==")
    duplicate_keys = (df.groupBy("raw_tag_name", "event_ts").count().filter(F.col("count") > 1).count())
    print(f"duplicate keys: {duplicate_keys:,}\n")

    print("== 6. Tag naming style per site (sample) ==")
    for site in [r["site"] for r in df.select("site").distinct().orderBy("site").collect()]:
        print(f"-- {site}")
        (df.filter(F.col("site") == site).select("raw_tag_name").distinct()
           .orderBy("raw_tag_name").limit(4).show(truncate=False))

    print("== 7. Bearing temperature by site (Good quality only) -> look for a unit mismatch ==")
    # 三个站点的命名不同,用不区分大小写的正则同时匹配 TMP 和 BearingTemp
    (df.filter(F.col("raw_tag_name").rlike("(?i)(tmp|bearingtemp)$") & (F.col("quality") == "Good"))
       .groupBy("site")
       .agg(F.round(F.avg("value"), 1).alias("avg_value"),
            F.round(F.min("value"), 1).alias("min_value"),
            F.round(F.max("value"), 1).alias("max_value"))
       .orderBy("site").show())

    print("== 8. Delta table history ==")
    (DeltaTable.forPath(spark, path).history()
        .select("version", "timestamp", "operation").show(10, truncate=False))

    spark.stop()


if __name__ == "__main__":
    main()
