"""
评估 Silver 层的标准化效果和数据质量规则的检测效果。
注意: 这里读取 ground truth 仅用于评估,数据流水线本身从不读取它。

用法:
  uv run python -m src.pipelines.evaluate_dq
"""
from __future__ import annotations

from pyspark.sql import functions as F

from src import settings
from src.common.spark_session import get_spark


def main() -> None:
    spark = get_spark("evaluate-dq", driver_memory="8g")
    silver = spark.read.format("delta").load(str(settings.SILVER_TELEMETRY_PATH))

    print("\n== 1. Standardization check: bearing temperature (degC) by site, usable rows only ==")
    print("   (Bronze showed THO avg 138 because it was degF; after Silver all sites should be comparable)")
    (silver.filter((F.col("tag_name") == "BEARING_TEMP") & F.col("value_clean").isNotNull())
           .groupBy("site_code")
           .agg(F.round(F.avg("value_clean"), 1).alias("avg_degC"),
                F.round(F.min("value_clean"), 1).alias("min_degC"),
                F.round(F.max("value_clean"), 1).alias("max_degC"))
           .orderBy("site_code").show())

    print("== 2. Rule hits and status by site ==")
    (silver.groupBy("site_code")
           .agg(F.count("*").alias("rows"),
                F.sum(F.col("is_bad_quality").cast("int")).alias("bad_quality"),
                F.sum(F.col("is_out_of_range").cast("int")).alias("out_of_range"),
                F.sum(F.col("is_spike").cast("int")).alias("spike"),
                F.sum(F.col("is_stuck").cast("int")).alias("stuck"),
                F.sum(F.when(F.col("dq_status") == "GOOD", 1).otherwise(0)).alias("good"),
                F.sum(F.when(F.col("dq_status") == "SUSPECT", 1).otherwise(0)).alias("suspect"),
                F.sum(F.when(F.col("dq_status") == "BAD", 1).otherwise(0)).alias("bad"))
           .orderBy("site_code").show())

    print("== 3. Stuck-sensor detection vs ground truth ==")
    events = (spark.read.option("header", True).csv(str(settings.GROUND_TRUTH_DIR / "dq_events.csv"))
              .filter(F.col("event_type") == "STUCK_SENSOR")
              .select("raw_tag_name",
                      F.col("start_ts").cast("timestamp").alias("start_ts"),
                      F.col("end_ts").cast("timestamp").alias("end_ts")))
    in_window = ((F.col("s.raw_tag_name") == F.col("e.raw_tag_name"))
                 & (F.col("s.event_ts") >= F.col("e.start_ts"))
                 & (F.col("s.event_ts") <= F.col("e.end_ts")))

    per_event = (silver.alias("s").join(events.alias("e"), in_window, "inner")
                 .groupBy(F.col("e.raw_tag_name"), F.col("e.start_ts"), F.col("e.end_ts"))
                 .agg(F.count("*").alias("rows_in_window"),
                      F.sum(F.col("s.is_stuck").cast("int")).alias("flagged_rows"),
                      F.max("s.value_std").alias("max_value_std"))
                 .withColumn("flag_ratio", F.round(F.col("flagged_rows") / F.col("rows_in_window"), 3))
                 # 冻结在 0 的传感器无法与"停机读数为 0"区分,属于规则的已知盲区
                 .withColumn("detectable", F.col("max_value_std") > 0)
                 .orderBy("raw_tag_name"))
    per_event.show(50, truncate=False)

    detectable = per_event.filter("detectable")
    n_detectable = detectable.count()
    n_hit = detectable.filter(F.col("flag_ratio") >= 0.8).count()
    print(f"Recall (detectable events with >=80% rows flagged): {n_hit}/{n_detectable}")

    flagged_total = silver.filter("is_stuck").count()
    flagged_in_truth = silver.filter("is_stuck").alias("s").join(events.alias("e"), in_window, "left_semi").count()
    precision = flagged_in_truth / flagged_total if flagged_total else float("nan")
    print(f"Precision (flagged rows inside a true stuck window): {flagged_in_truth:,}/{flagged_total:,} = {precision:.3f}\n")

    print("== 4. Spike rule sanity check ==")
    print("   The simulator injects spikes with p=0.0005 per row but does not log them in ground truth,")
    total_rows = silver.count()
    spikes = silver.filter("is_spike").count()
    print(f"   expected order of magnitude ~ {int(total_rows * 0.0005):,}, detected = {spikes:,}\n")

    print("== 5. Completeness by site (outages show up as missing rows) ==")
    dq = spark.read.format("delta").load(str(settings.SILVER_DQ_SUMMARY_PATH))
    dq.groupBy("site_code").agg(F.round(F.avg("completeness_pct"), 2).alias("avg_completeness_pct"),
                                F.round(F.avg("usable_pct"), 2).alias("avg_usable_pct")).orderBy("site_code").show()
    print("   Worst 5 equipment-days:")
    (dq.groupBy("event_date", "equipment_uid")
       .agg(F.round(F.avg("completeness_pct"), 2).alias("completeness_pct"))
       .orderBy("completeness_pct").show(5))

    spark.stop()


if __name__ == "__main__":
    main()
