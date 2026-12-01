"""
Gold 层: 从 Silver 构建面向分析的星型模型(维度表 + 事实表)。

要点:
  1. 维度表用代理键(surrogate key),键值按自然键排序生成,重复运行结果一致
  2. 班次按各站点"本地时间"划分,所以先把 UTC 转成本地时间
  3. 设备可用率 = 负载 tag 判定为"运行中"的采样数 / 负载 tag 的有效采样数
  4. 事实表都是小时或班次粒度的聚合,数据量很小,适合 Power BI 导入

用法:
  uv run python -m src.pipelines.build_gold
"""
from __future__ import annotations

import argparse
import logging
from datetime import timedelta

from pyspark import StorageLevel
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src import settings
from src.common.spark_session import get_spark

LOG = logging.getLogger("gold")

# 站点时区(假设值,用于划分班次)
SITE_TIMEZONES = {"SUD": "America/Toronto", "THO": "America/Winnipeg", "VBY": "America/Goose_Bay"}
SHIFT_START_HOUR = 7    # 白班 07:00-19:00,夜班 19:00-次日 07:00(本地时间)
SHIFT_END_HOUR = 19

# 每种设备类型用哪个 tag 判断"是否在运行"
LOAD_TAG_BY_TYPE = {"PUMP": "MOTOR_CURRENT", "FAN": "MOTOR_CURRENT", "CRUSHER": "MOTOR_POWER"}
RUNNING_THRESHOLD_RATIO = 0.10   # 负载 tag 读数超过量程上限的 10% 视为运行中

# 设备级事实表的度量列(小时表和班次表共用)
EQUIPMENT_MEASURES = [
    "load_valid_samples", "running_samples", "availability_pct", "data_coverage_pct",
    "avg_running_load", "avg_vibration", "max_vibration", "avg_bearing_temp", "max_bearing_temp",
    "dq_good_pct",
]


# -----------------------------------------------------------------------------
# 通用工具
# -----------------------------------------------------------------------------
def read_delta(spark: SparkSession, path) -> DataFrame:
    """读取一张 Delta 表。"""
    return spark.read.format("delta").load(str(path))


def write_gold(spark: SparkSession, df: DataFrame, table: str) -> DataFrame:
    """
    把 DataFrame 写成 Gold Delta 表(整表覆盖),再读回来返回。
    读回的好处: 后续事实表引用的是已落盘的维度表,代理键保证一致。
    Gold 表数据量小,合并成 1 个文件即可。
    """
    path = settings.gold_path(table)
    (df.coalesce(1).write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true").save(str(path)))
    written = read_delta(spark, path)
    LOG.info("gold.%s written | rows=%s", table, f"{written.count():,}")
    return written


def to_date_key(col: Column) -> Column:
    """把日期转成 yyyymmdd 整数(日期维度的主键,如 20260105)。"""
    return F.date_format(col, "yyyyMMdd").cast("int")


# -----------------------------------------------------------------------------
# 维度表
# -----------------------------------------------------------------------------
def build_dim_site(spark: SparkSession) -> DataFrame:
    """站点维度: 站点名来自资产表,时区来自本文件顶部的配置。缺时区直接报错。"""
    asset = read_delta(spark, settings.SILVER_REF_ASSET_PATH)
    tz_df = spark.createDataFrame(list(SITE_TIMEZONES.items()), ["site_code", "timezone"])
    sites = asset.select("site_code", "site_name").distinct().join(tz_df, on="site_code", how="left")
    if sites.filter(F.col("timezone").isNull()).count() > 0:
        raise ValueError("Some sites have no timezone configured in SITE_TIMEZONES")
    return (sites.withColumn("site_key", F.row_number().over(Window.orderBy("site_code")))
                 .select("site_key", "site_code", "site_name", "timezone"))


def build_dim_equipment(spark: SparkSession, dim_site: DataFrame) -> DataFrame:
    """设备维度: 把站点、区域、设备类型、层级路径放在一张宽表里(星型模型的反规范化)。"""
    asset = read_delta(spark, settings.SILVER_REF_ASSET_PATH)
    return (asset.join(dim_site.select("site_key", "site_code"), on="site_code", how="inner")
                 .withColumn("equipment_key", F.row_number().over(Window.orderBy("equipment_uid")))
                 .select("equipment_key", "equipment_uid", "site_key", "site_code", "site_name",
                         "area_code", "area_name", "equipment_id", "equipment_type",
                         "equipment_name", "hierarchy_path"))


def build_dim_tag(spark: SparkSession, dim_equipment: DataFrame) -> DataFrame:
    """
    tag 维度: 来自 tag 映射表。保留原始 tag 名和原始单位,方便追溯数据来源。
    is_load_tag 标记该 tag 是否是判断设备运行状态的"负载 tag"。
    """
    tag_map = read_delta(spark, settings.SILVER_REF_TAG_PATH)
    is_load = F.lit(False)
    for equipment_type, tag_name in LOAD_TAG_BY_TYPE.items():
        is_load = is_load | ((F.col("equipment_type") == equipment_type) & (F.col("tag_name") == tag_name))
    return (tag_map
            .join(dim_equipment.select("equipment_uid", "equipment_key", "equipment_type"),
                  on="equipment_uid", how="inner")
            .withColumn("tag_key", F.row_number().over(Window.orderBy("tag_uid")))
            .withColumn("is_load_tag", is_load)
            .select("tag_key", "tag_uid", "equipment_key", "equipment_uid", "tag_name", "quantity",
                    F.col("canonical_unit").alias("unit"), "is_load_tag", "valid_min", "valid_max",
                    "raw_tag_name", "raw_unit"))


def build_dim_date(spark: SparkSession, silver: DataFrame) -> DataFrame:
    """日期维度: 覆盖数据范围,前后各多留一天(本地日期可能比 UTC 日期早或晚一天)。"""
    bounds = silver.agg(F.min("event_date").alias("d0"), F.max("event_date").alias("d1")).collect()[0]
    start, end = bounds["d0"] - timedelta(days=1), bounds["d1"] + timedelta(days=1)
    dates = spark.sql(f"SELECT explode(sequence(DATE'{start}', DATE'{end}', INTERVAL 1 DAY)) AS calendar_date")
    return dates.select(
        to_date_key(F.col("calendar_date")).alias("date_key"),
        "calendar_date",
        F.year("calendar_date").alias("year"),
        F.quarter("calendar_date").alias("quarter"),
        F.month("calendar_date").alias("month"),
        F.date_format("calendar_date", "MMMM").alias("month_name"),
        F.dayofmonth("calendar_date").alias("day_of_month"),
        F.dayofweek("calendar_date").alias("day_of_week"),        # 1 = 周日
        F.date_format("calendar_date", "EEEE").alias("day_name"),
        F.weekofyear("calendar_date").alias("week_of_year"),
        F.dayofweek("calendar_date").isin(1, 7).alias("is_weekend"))


def build_dim_shift(spark: SparkSession) -> DataFrame:
    """班次维度: 白班和夜班各一行,12 小时倒班在矿山很常见。"""
    rows = [(1, "DAY", f"{SHIFT_START_HOUR:02d}:00-{SHIFT_END_HOUR:02d}:00"),
            (2, "NIGHT", f"{SHIFT_END_HOUR:02d}:00-{SHIFT_START_HOUR:02d}:00")]
    return (spark.createDataFrame(rows, ["shift_key", "shift_name", "shift_hours"])
                 .withColumn("shift_key", F.col("shift_key").cast("int")))


# -----------------------------------------------------------------------------
# 时间处理
# -----------------------------------------------------------------------------
def add_local_time(df: DataFrame, dim_site: DataFrame) -> DataFrame:
    """
    给遥测数据增加: 小时起点(UTC 和本地)、本地日期、班次、班次所属日期。
    夜班跨午夜: 本地 00:00-07:00 的数据属于"前一天开始的夜班",所以 shift_date 要减一天。
    """
    sites = F.broadcast(dim_site.select("site_code", "site_key", "timezone"))
    df = (df.join(sites, on="site_code", how="inner")
            .withColumn("hour_start_utc", F.date_trunc("hour", F.col("event_ts")))
            .withColumn("hour_start_local", F.from_utc_timestamp(F.col("hour_start_utc"), F.col("timezone")))
            .withColumn("local_hour", F.hour("hour_start_local"))
            .withColumn("local_date", F.to_date("hour_start_local")))
    is_day = (F.col("local_hour") >= SHIFT_START_HOUR) & (F.col("local_hour") < SHIFT_END_HOUR)
    shift_date = F.when(F.col("local_hour") < SHIFT_START_HOUR,
                        F.date_sub(F.col("local_date"), 1)).otherwise(F.col("local_date"))
    return (df.withColumn("shift_key", F.when(is_day, 1).otherwise(2))
              .withColumn("shift_date", shift_date)
              .withColumn("date_key", to_date_key(F.col("local_date")))
              .withColumn("shift_date_key", to_date_key(F.col("shift_date"))))


# -----------------------------------------------------------------------------
# 事实表
# -----------------------------------------------------------------------------
def build_fact_tag_hourly(base: DataFrame, dim_tag: DataFrame, expected_per_hour: int) -> DataFrame:
    """tag × 小时: 各 tag 每小时的统计值和数据质量计数。"""
    agg = (base.groupBy("tag_uid", "site_key", "hour_start_utc", "hour_start_local", "date_key")
           .agg(F.count("*").alias("sample_count"),
                F.count("value_clean").alias("valid_count"),     # count(col) 不计 NULL
                F.sum((F.col("dq_status") == "GOOD").cast("int")).alias("good_count"),
                F.sum((F.col("dq_status") == "SUSPECT").cast("int")).alias("suspect_count"),
                F.sum((F.col("dq_status") == "BAD").cast("int")).alias("bad_count"),
                F.round(F.avg("value_clean"), 4).alias("avg_value"),
                F.round(F.min("value_clean"), 4).alias("min_value"),
                F.round(F.max("value_clean"), 4).alias("max_value"),
                F.round(F.stddev("value_clean"), 4).alias("stddev_value")))
    keys = F.broadcast(dim_tag.select("tag_uid", "tag_key", "equipment_key"))
    return (agg.join(keys, on="tag_uid", how="inner")
               .withColumn("completeness_pct", F.round(100.0 * F.col("sample_count") / expected_per_hour, 2))
               .withColumn("usable_pct", F.round(100.0 * F.col("valid_count") / expected_per_hour, 2))
               .select("tag_key", "equipment_key", "site_key", "date_key", "hour_start_utc", "hour_start_local",
                       "sample_count", "valid_count", "good_count", "suspect_count", "bad_count",
                       "avg_value", "min_value", "max_value", "stddev_value",
                       "completeness_pct", "usable_pct"))


def prepare_equipment_base(base: DataFrame, dim_tag: DataFrame) -> DataFrame:
    """
    给每行加上设备级聚合要用的标记:
      load_valid : 该行是负载 tag 且有有效值(1/0)
      is_running : 该行是负载 tag 且读数超过量程上限的 10%(1/0)
    """
    tags = F.broadcast(dim_tag.select("tag_uid", "equipment_key", "is_load_tag", "valid_max"))
    df = base.join(tags, on="tag_uid", how="inner")
    running = F.coalesce(
        F.col("is_load_tag") & (F.col("value_clean") > RUNNING_THRESHOLD_RATIO * F.col("valid_max")),
        F.lit(False))
    return (df.withColumn("load_valid", (F.col("is_load_tag") & F.col("value_clean").isNotNull()).cast("int"))
              .withColumn("is_running", running.cast("int")))


def aggregate_equipment(df: DataFrame, group_cols: list[str], expected_load_samples: int) -> DataFrame:
    """
    设备级聚合,小时表和班次表共用,只是分组列不同。
      availability_pct  = 运行采样数 / 有效负载采样数 * 100
      data_coverage_pct = 有效负载采样数 / 理论采样数 * 100(用来识别不完整的班次)
    try_divide: Spark 4 默认开启 ANSI 模式,除以 0 会报错,这里改成返回 NULL。
    """
    is_vib = F.col("tag_name") == "VIBRATION"
    is_temp = F.col("tag_name") == "BEARING_TEMP"
    agg = df.groupBy(*group_cols).agg(
        F.sum("load_valid").alias("load_valid_samples"),
        F.sum("is_running").alias("running_samples"),
        F.avg(F.when(F.col("is_running") == 1, F.col("value_clean"))).alias("avg_running_load"),
        F.avg(F.when(is_vib, F.col("value_clean"))).alias("avg_vibration"),
        F.max(F.when(is_vib, F.col("value_clean"))).alias("max_vibration"),
        F.avg(F.when(is_temp, F.col("value_clean"))).alias("avg_bearing_temp"),
        F.max(F.when(is_temp, F.col("value_clean"))).alias("max_bearing_temp"),
        F.avg((F.col("dq_status") == "GOOD").cast("int")).alias("_good_ratio"))
    return (agg
            .withColumn("availability_pct",
                        F.round(100.0 * F.try_divide(F.col("running_samples"), F.col("load_valid_samples")), 2))
            .withColumn("data_coverage_pct",
                        F.round(100.0 * F.col("load_valid_samples") / F.lit(float(expected_load_samples)), 2))
            .withColumn("dq_good_pct", F.round(100.0 * F.col("_good_ratio"), 2))
            .withColumn("avg_running_load", F.round("avg_running_load", 3))
            .withColumn("avg_vibration", F.round("avg_vibration", 3))
            .withColumn("max_vibration", F.round("max_vibration", 3))
            .withColumn("avg_bearing_temp", F.round("avg_bearing_temp", 2))
            .withColumn("max_bearing_temp", F.round("max_bearing_temp", 2))
            .drop("_good_ratio"))


def build_fact_dq_daily(spark: SparkSession, dim_tag: DataFrame, dim_equipment: DataFrame) -> DataFrame:
    """tag × 天: 把 Silver 的每日质量汇总换成维度键,供数据治理看板使用(日期按 UTC 日)。"""
    dq = (read_delta(spark, settings.SILVER_DQ_SUMMARY_PATH)
          .withColumn("tag_uid", F.concat_ws(".", "equipment_uid", "tag_name")))
    keys = F.broadcast(dim_tag.select("tag_uid", "tag_key", "equipment_key")
                       .join(dim_equipment.select("equipment_key", "site_key"), on="equipment_key"))
    return (dq.join(keys, on="tag_uid", how="inner")
              .select("tag_key", "equipment_key", "site_key",
                      to_date_key(F.col("event_date")).alias("date_key"),
                      "row_count", "expected_rows",
                      F.col("is_bad_quality_rows").alias("bad_quality_rows"),
                      F.col("is_out_of_range_rows").alias("out_of_range_rows"),
                      F.col("is_spike_rows").alias("spike_rows"),
                      F.col("is_stuck_rows").alias("stuck_rows"),
                      F.col("is_questionable_rows").alias("questionable_rows"),
                      F.col("is_late_arrival_rows").alias("late_arrival_rows"),
                      "good_rows", "completeness_pct", "usable_pct"))


# -----------------------------------------------------------------------------
# 自检报告与主流程
# -----------------------------------------------------------------------------
def print_sanity_report(spark: SparkSession) -> None:
    """打印几项自检结果,用来判断 Gold 层数字是否合理。"""
    f_hour = read_delta(spark, settings.gold_path("fact_equipment_hourly"))
    f_shift = read_delta(spark, settings.gold_path("fact_equipment_shift"))
    dim_site = read_delta(spark, settings.gold_path("dim_site"))
    dim_eq = read_delta(spark, settings.gold_path("dim_equipment"))

    print("\n== Average availability by site (hourly) ==")
    (f_hour.join(dim_site, "site_key").groupBy("site_code")
           .agg(F.round(F.avg("availability_pct"), 2).alias("avg_availability_pct"),
                F.round(F.avg("data_coverage_pct"), 2).alias("avg_coverage_pct"))
           .orderBy("site_code").show())

    print("== 5 lowest-availability shifts (coverage >= 80%) ==")
    (f_shift.filter(F.col("data_coverage_pct") >= 80)
            .join(dim_eq.select("equipment_key", "equipment_uid"), "equipment_key")
            .select("equipment_uid", "shift_date_key", "shift_key", "availability_pct", "max_vibration")
            .orderBy("availability_pct").show(5))

    print("== Shift row counts per site (partial shifts at the edges have low coverage) ==")
    (f_shift.join(dim_site, "site_key").groupBy("site_code")
            .agg(F.count("*").alias("rows"),
                 F.sum((F.col("data_coverage_pct") < 80).cast("int")).alias("low_coverage_shifts"))
            .orderBy("site_code").show())


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Build the Gold star schema from Silver.")
    p.add_argument("--expected-interval-sec", type=int, default=10,
                   help="Sampling interval used by the simulator (for coverage metrics)")
    p.add_argument("--driver-memory", default="8g")
    p.add_argument("--cores", type=int, default=4)
    return p.parse_args()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = parse_args()
    spark = get_spark("build-gold", driver_memory=args.driver_memory, shuffle_partitions=16, cores=args.cores)
    try:
        silver = (read_delta(spark, settings.SILVER_TELEMETRY_PATH)
                  .select("tag_uid", "tag_name", "site_code", "event_ts", "event_date", "value_clean", "dq_status"))

        # ---- 维度表(先写再读回,保证事实表使用的是已落盘的代理键) ----
        dim_site = write_gold(spark, build_dim_site(spark), "dim_site")
        dim_equipment = write_gold(spark, build_dim_equipment(spark, dim_site), "dim_equipment")
        dim_tag = write_gold(spark, build_dim_tag(spark, dim_equipment), "dim_tag")
        write_gold(spark, build_dim_date(spark, silver), "dim_date")
        write_gold(spark, build_dim_shift(spark), "dim_shift")

        # ---- 事实表 ----
        per_hour = 3600 // args.expected_interval_sec
        base = add_local_time(silver, dim_site).persist(StorageLevel.MEMORY_AND_DISK)  # 被多次使用,缓存起来

        write_gold(spark, build_fact_tag_hourly(base, dim_tag, per_hour), "fact_tag_hourly")

        equip_base = prepare_equipment_base(base, dim_tag)
        hourly = aggregate_equipment(
            equip_base,
            ["equipment_key", "site_key", "hour_start_utc", "hour_start_local",
             "date_key", "shift_date_key", "shift_key"],
            expected_load_samples=per_hour)
        write_gold(spark, hourly.select("equipment_key", "site_key", "date_key", "shift_date_key", "shift_key",
                                        "hour_start_utc", "hour_start_local", *EQUIPMENT_MEASURES),
                   "fact_equipment_hourly")

        shift = aggregate_equipment(
            equip_base,
            ["equipment_key", "site_key", "shift_date_key", "shift_key"],
            expected_load_samples=per_hour * (SHIFT_END_HOUR - SHIFT_START_HOUR))   # 12 小时班
        write_gold(spark, shift.select("equipment_key", "site_key", "shift_date_key", "shift_key",
                                       *EQUIPMENT_MEASURES),
                   "fact_equipment_shift")
        base.unpersist()

        write_gold(spark, build_fact_dq_daily(spark, dim_tag, dim_equipment), "fact_dq_daily")
        print_sanity_report(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
