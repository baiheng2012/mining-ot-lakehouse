"""
Silver 层: 把 Bronze 原始数据"清洗、标准化、打质量标记"。

处理步骤:
  1. 关联 tag 映射表,映射不上的行进入隔离区(quarantine)
  2. 去重: 同一 tag 同一事件时间只保留一行
  3. 值标准化: 识别坏值(含哨兵值)置 NULL,按映射表换算成标准单位
  4. 数据质量规则: 范围、尖峰、传感器卡死
  5. 汇总质量状态 dq_status 和可直接使用的 value_clean
  6. 写入 Silver 表,并生成每日数据质量汇总

核心原则: 打标记,不删除。所有有问题的行都保留,并说明原因。

用法:
  uv run python -m src.pipelines.silver_telemetry
"""
from __future__ import annotations

import argparse
import logging
import time

import yaml
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src import settings
from src.common.spark_session import get_spark

LOG = logging.getLogger("silver")


def load_rules() -> dict:
    """读取数据质量规则配置。"""
    with open(settings.CONFIG_DIR / "dq_rules.yaml", "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def read_bronze(spark: SparkSession) -> DataFrame:
    """读取 Bronze 遥测表,并把列名统一成 Silver 使用的命名。"""
    return (spark.read.format("delta").load(str(settings.BRONZE_TELEMETRY_PATH))
            .withColumnRenamed("site", "site_code")
            .withColumnRenamed("value", "value_raw")
            .withColumnRenamed("quality", "quality_raw")
            .withColumnRenamed("_ingested_at", "_bronze_ingested_at"))


def attach_tag_mapping(spark: SparkSession, bronze_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """
    左连接 tag 映射表(小表,用广播连接)。
    返回 (mapped, unmapped): 映射成功的行继续处理,映射失败的行进隔离区。
    """
    tag_map = spark.read.format("delta").load(str(settings.SILVER_REF_TAG_PATH))
    joined = bronze_df.join(F.broadcast(tag_map), on=["site_code", "raw_tag_name"], how="left")
    mapped = joined.filter(F.col("tag_uid").isNotNull())
    unmapped = joined.filter(F.col("tag_uid").isNull()).select(*bronze_df.columns)
    return mapped, unmapped


def deduplicate(df: DataFrame) -> DataFrame:
    """
    去重: 同一 (tag_uid, event_ts) 只保留一行。
    用 row_number 并指定排序规则(先到达的优先),保证结果可重复、可解释。
    """
    w = Window.partitionBy("tag_uid", "event_ts").orderBy(F.col("ingest_ts").asc(), F.col("_source_file").asc())
    return df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")


def standardize_values(df: DataFrame, sentinel_values: list[float]) -> DataFrame:
    """
    R001 + R005 + 单位标准化:
      - is_bad_quality: 质量为 Bad、值为 NULL/NaN、或等于哨兵值
      - is_questionable: 质量为 Questionable
      - value_std: 坏值为 NULL,其余按映射表换算成标准单位(value * scale + offset)
    """
    is_null_or_nan = F.col("value_raw").isNull() | F.isnan("value_raw")
    is_sentinel = F.col("value_raw").isin(sentinel_values)
    is_bad = F.coalesce((F.col("quality_raw") == "Bad") | is_null_or_nan | is_sentinel, F.lit(False))
    return (df.withColumn("is_bad_quality", is_bad)
              .withColumn("is_questionable", F.col("quality_raw") == "Questionable")
              .withColumn("value_std",
                          F.when(~F.col("is_bad_quality"),
                                 F.col("value_raw") * F.col("conv_scale") + F.col("conv_offset"))))


def apply_dq_rules(df: DataFrame, rules: dict) -> DataFrame:
    """应用 R002 范围、R003 尖峰、R004 传感器卡死三条规则,各自生成布尔标记列。"""
    spike_cfg = rules["global"]["spike"]
    stuck_cfg = rules["global"]["stuck"]
    w_asc = Window.partitionBy("tag_uid").orderBy("event_ts")
    w_desc = Window.partitionBy("tag_uid").orderBy(F.col("event_ts").desc())

    # --- R002: 物理范围 ---
    df = df.withColumn(
        "is_out_of_range",
        F.coalesce((F.col("value_std") < F.col("valid_min")) | (F.col("value_std") > F.col("valid_max")),
                   F.lit(False)))

    # --- R003: 尖峰(孤立点检测) ---
    # 当前值与前后两点均值偏离过大,并且前后两点彼此接近(排除启停造成的正常阶跃)
    prev_v = F.lag("value_std").over(w_asc)
    next_v = F.lead("value_std").over(w_asc)
    abs_floor = spike_cfg["abs_floor_ratio"] * F.abs(F.col("valid_max"))
    neighbor_avg = (prev_v + next_v) / 2.0
    deviation = F.abs(F.col("value_std") - neighbor_avg)
    reference_scale = F.greatest(F.abs(neighbor_avg), abs_floor)
    neighbors_agree = (F.abs(prev_v - next_v)
                       <= spike_cfg["neighbor_agreement_ratio"] * F.greatest(F.abs(prev_v), F.abs(next_v), abs_floor))
    df = df.withColumn(
        "is_spike",
        F.coalesce(neighbors_agree & (deviation > spike_cfg["relative_deviation"] * reference_scale),
                   F.lit(False)))

    # --- R004: 传感器卡死 ---
    # 思路: 把"数值连续不变"看成一段游程(run),游程的持续时间 = 下一段游程的起点 - 本段起点。
    # 只用"从开头累积"的窗口框架,计算量与行数成正比;
    # 不使用"到末尾"的窗口框架,因为 Spark 对它的实现在大分区上会退化成平方级。
    w_upto_now = w_asc.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    w_before = w_asc.rowsBetween(Window.unboundedPreceding, -1)
    w_desc_before = w_desc.rowsBetween(Window.unboundedPreceding, -1)

    # 第 1 步: 标记游程起点。坏值(NULL)视为透明,不会打断游程
    prev_known = F.last("value_std", ignorenulls=True).over(w_before)
    starts_new_run = F.col("value_std").isNotNull() & (prev_known.isNull() | (F.col("value_std") != prev_known))
    if stuck_cfg["ignore_zero"]:
        # 读数为 0 时每行各自成为一个游程,持续时间很短,永远不会被判为卡死
        starts_new_run = starts_new_run | (F.col("value_std") == 0)
    # 先把"是否起点"物化成一列,避免把窗口函数嵌套在另一个窗口函数里
    df = df.withColumn("_starts_new_run", starts_new_run)
    run_start_marker = F.when(F.col("_starts_new_run"), F.col("event_ts"))

    # 第 2 步: 本游程的起点时间(向前累积,取最近一次起点)
    df = df.withColumn("_run_start_ts", F.last(run_start_marker, ignorenulls=True).over(w_upto_now))
    # 第 3 步: 下一游程的起点时间(按时间倒序向前累积,取离当前行最近的、时间更晚的起点)
    df = df.withColumn("_next_run_start_ts", F.last(run_start_marker, ignorenulls=True).over(w_desc_before))
    # 第 4 步: 最后一个游程没有"下一个起点",用该 tag 的最大时间代替
    df = df.withColumn("_tag_max_ts", F.max("event_ts").over(Window.partitionBy("tag_uid")))

    run_seconds = (F.coalesce(F.col("_next_run_start_ts"), F.col("_tag_max_ts")).cast("double")
                   - F.col("_run_start_ts").cast("double"))
    df = df.withColumn("is_stuck", F.coalesce(run_seconds >= stuck_cfg["min_duration_minutes"] * 60, F.lit(False)))
    return df.drop("_starts_new_run", "_run_start_ts", "_next_run_start_ts", "_tag_max_ts")




def finalize_columns(df: DataFrame, late_threshold_sec: float) -> DataFrame:
    """
    汇总质量状态并选出 Silver 最终列:
      dq_status  : BAD(任一规则命中) / SUSPECT(仅质量存疑) / GOOD
      value_clean: 下游分析直接使用的值,BAD 时为 NULL
    """
    is_bad = (F.col("is_bad_quality") | F.col("is_out_of_range") | F.col("is_spike") | F.col("is_stuck"))
    return (df
            .withColumn("dq_status", F.when(is_bad, "BAD").when(F.col("is_questionable"), "SUSPECT").otherwise("GOOD"))
            .withColumn("value_clean", F.when(~is_bad, F.col("value_std")))
            .withColumn("is_late_arrival",
                        (F.col("ingest_ts").cast("double") - F.col("event_ts").cast("double")) > late_threshold_sec)
            .select("tag_uid", "equipment_uid", "site_code", "tag_name", "raw_tag_name", "event_ts",
                    "value_raw", "value_std", "value_clean", F.col("canonical_unit").alias("unit"),
                    "quality_raw", "is_bad_quality", "is_out_of_range", "is_spike", "is_stuck",
                    "is_questionable", "dq_status", "is_late_arrival", "ingest_ts", "source_system",
                    "_source_file", "_bronze_ingested_at", "event_date"))


def write_dq_summary(spark: SparkSession, expected_interval_sec: int) -> None:
    """
    从已写入的 Silver 表生成"每日 x 每个 tag"的数据质量汇总,
    包括完整性(收到的行数 / 应收行数),用来量化网络中断造成的数据缺失。
    """
    silver = spark.read.format("delta").load(str(settings.SILVER_TELEMETRY_PATH))
    expected_rows = 86400 // expected_interval_sec

    def flag_sum(col: str) -> F.Column:
        return F.sum(F.col(col).cast("int")).alias(f"{col}_rows")

    summary = (silver.groupBy("event_date", "site_code", "equipment_uid", "tag_name")
               .agg(F.count("*").alias("row_count"),
                    flag_sum("is_bad_quality"), flag_sum("is_out_of_range"), flag_sum("is_spike"),
                    flag_sum("is_stuck"), flag_sum("is_questionable"), flag_sum("is_late_arrival"),
                    F.sum(F.when(F.col("dq_status") == "GOOD", 1).otherwise(0)).alias("good_rows"))
               .withColumn("expected_rows", F.lit(expected_rows))
               .withColumn("completeness_pct", F.round(100.0 * F.col("row_count") / F.col("expected_rows"), 2))
               .withColumn("usable_pct", F.round(100.0 * F.col("good_rows") / F.col("expected_rows"), 2)))
    (summary.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
            .save(str(settings.SILVER_DQ_SUMMARY_PATH)))
    LOG.info("dq_daily_summary written | rows=%d", summary.count())


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Build the Silver telemetry layer from Bronze.")
    p.add_argument("--expected-interval-sec", type=int, default=10,
                   help="Sampling interval used by the simulator, for completeness metrics")
    p.add_argument("--driver-memory", default="8g")
    p.add_argument("--cores",type=int, default=4)
    p.add_argument("--site", default=None, help="Process one site only (e.g. SUD), useful for smoke tests")
    return p.parse_args()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = parse_args()
    rules = load_rules()
    spark = get_spark("silver-telemetry", driver_memory=args.driver_memory, shuffle_partitions=32,cores=args.cores)
    t0 = time.time()
    try:
        # ---------- 阶段 A: 映射 + 隔离 + 去重 + 标准化,结果先落盘 ----------
        # 拆成两个阶段的好处: 每阶段完成后有日志可见,出错时不必从头重算,也避免一个巨大的执行计划
        bronze = read_bronze(spark)
        if args.site:
           bronze = bronze.filter(F.col("site_code")==args.site)
        mapped, unmapped = attach_tag_mapping(spark, bronze)

        LOG.info("Stage A.1: writing quarantine table (unmapped rows)")
        (unmapped.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
                 .save(str(settings.SILVER_QUARANTINE_PATH)))

        LOG.info("Stage A.2: dedup + standardize -> stage table")
        staged = standardize_values(deduplicate(mapped), rules["global"]["sentinel_values"])
        (staged.repartition("site_code", "event_date")      # 先按分区列重分区,避免写出大量小文件
               .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
               .partitionBy("site_code", "event_date").save(str(settings.SILVER_STAGE_PATH)))
        LOG.info("Stage A done | %.0fs elapsed", time.time() - t0)

        # ---------- 阶段 B: 数据质量规则,写入 Silver ----------
        LOG.info("Stage B: applying DQ rules -> silver table")
        stage_df = spark.read.format("delta").load(str(settings.SILVER_STAGE_PATH))
        result = finalize_columns(apply_dq_rules(stage_df, rules), rules["global"]["late_arrival_threshold_sec"])
        (result.repartition("site_code", "event_date")
               .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
               .partitionBy("site_code", "event_date").save(str(settings.SILVER_TELEMETRY_PATH)))
        LOG.info("Stage B done | %.0fs elapsed", time.time() - t0)

        # ---------- 行数核对 ----------
        def rows_of(path) -> int:
            return spark.read.format("delta").load(str(path)).count()

        #bronze_rows = rows_of(settings.BRONZE_TELEMETRY_PATH)
        bronze_rows = bronze.count()
        quarantine_rows = rows_of(settings.SILVER_QUARANTINE_PATH)
        silver_rows = rows_of(settings.SILVER_TELEMETRY_PATH)
        LOG.info("Rows | bronze=%s quarantined=%s duplicates_removed=%s silver=%s",
                 f"{bronze_rows:,}", f"{quarantine_rows:,}",
                 f"{bronze_rows - quarantine_rows - silver_rows:,}", f"{silver_rows:,}")

        write_dq_summary(spark, args.expected_interval_sec)
        LOG.info("All done | %.0fs total", time.time() - t0)
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
