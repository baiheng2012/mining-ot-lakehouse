"""
Bronze 层摄入: 把落地区的原始 Parquet 文件"原样、增量、幂等"地写入 Delta 表。

Bronze 层的原则:
  1. 不清洗、不修改业务数据,脏数据原样保留(重复、乱序、-9999 等都留着)
  2. 只补充技术元数据: 来源文件、摄入时间,方便审计和血缘追踪
  3. 只追加(append-only),可随时从 Bronze 重新计算下游

增量机制: Spark Structured Streaming 的 availableNow 触发器 + checkpoint。
重复运行脚本时,只会处理新到达的文件(类似 Databricks Auto Loader)。

用法:
  uv run python -m src.pipelines.bronze_ingest
  uv run python -m src.pipelines.bronze_ingest --full-refresh   # 清空 Bronze 重新摄入
"""
from __future__ import annotations

import argparse
import logging
import shutil
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

from src import settings
from src.common.spark_session import get_spark

LOG = logging.getLogger("bronze")

# 流式读取必须显式提供 schema。
# site 和 date 不在 Parquet 文件内部,而是从目录名 site=.../date=... 解析出来的分区列。
RAW_SCHEMA = StructType([
    StructField("raw_tag_name", StringType(), True),
    StructField("event_ts", TimestampType(), True),
    StructField("value", DoubleType(), True),
    StructField("quality", StringType(), True),
    StructField("ingest_ts", TimestampType(), True),
    StructField("source_system", StringType(), True),
    StructField("site", StringType(), True),   # 分区列
    StructField("date", StringType(), True),   # 分区列
])


def count_delta_rows(spark: SparkSession, path: Path) -> int:
    """返回 Delta 表的行数;表不存在时返回 0。"""
    if not DeltaTable.isDeltaTable(spark, str(path)):
        return 0
    return spark.read.format("delta").load(str(path)).count()


def ingest_telemetry(spark: SparkSession, max_files_per_trigger: int) -> None:
    """用 availableNow 流式任务,把落地区新文件增量写入 Bronze 遥测表。"""
    rows_before = count_delta_rows(spark, settings.BRONZE_TELEMETRY_PATH)

    raw_stream = (
        spark.readStream
        .schema(RAW_SCHEMA)
        .option("maxFilesPerTrigger", max_files_per_trigger)  # 每个微批最多处理的文件数
        .parquet(str(settings.RAW_DIR))
    )

    bronze_df = (
        raw_stream
        # _metadata 是 Spark 内置的隐藏列,file_path 是该行所在的源文件路径
        .select("*", F.col("_metadata.file_path").alias("_source_file"))
        .withColumn("_ingested_at", F.current_timestamp())      # 摄入时间
        .withColumn("event_date", F.to_date(F.col("date")))     # 分区列转成日期类型
        .drop("date")
    )

    query = (
        bronze_df.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", str(settings.CHECKPOINT_DIR / "bronze_telemetry"))
        .partitionBy("site", "event_date")
        .trigger(availableNow=True)   # 处理完当前所有新文件后自动停止
        .start(str(settings.BRONZE_TELEMETRY_PATH))
    )
    query.awaitTermination()

    rows_after = count_delta_rows(spark, settings.BRONZE_TELEMETRY_PATH)
    LOG.info("Telemetry ingestion finished | rows before=%s, after=%s, new=%s",
             f"{rows_before:,}", f"{rows_after:,}", f"{rows_after - rows_before:,}")


def ingest_tag_catalog(spark: SparkSession) -> None:
    """把原始 tag 目录(CSV)整表覆盖写入 Bronze。目录是小型参考数据,覆盖写即可。"""
    catalog_df = (
        spark.read.option("header", True)
        .csv(str(settings.REFERENCE_DIR / "source_tag_catalog.csv"))
        .withColumn("_ingested_at", F.current_timestamp())
    )
    catalog_df.write.format("delta").mode("overwrite").save(str(settings.BRONZE_TAG_CATALOG_PATH))
    LOG.info("Tag catalog ingested | rows=%d", catalog_df.count())


def parse_args() -> argparse.Namespace:
    """解析命令行参数。"""
    p = argparse.ArgumentParser(description="Ingest raw OT telemetry into the Bronze Delta layer.")
    p.add_argument("--full-refresh", action="store_true",
                   help="Delete Bronze table and checkpoint, then re-ingest everything")
    p.add_argument("--max-files-per-trigger", type=int, default=60)
    return p.parse_args()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = parse_args()

    if args.full_refresh:
        # 表和 checkpoint 必须一起删,否则 checkpoint 认为文件已处理过,不会再摄入
        LOG.warning("Full refresh requested: deleting Bronze telemetry table and its checkpoint")
        shutil.rmtree(settings.BRONZE_TELEMETRY_PATH, ignore_errors=True)
        shutil.rmtree(settings.CHECKPOINT_DIR / "bronze_telemetry", ignore_errors=True)

    spark = get_spark("bronze-ingest")
    try:
        ingest_telemetry(spark, args.max_files_per_trigger)
        ingest_tag_catalog(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
