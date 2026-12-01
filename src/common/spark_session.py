"""
统一创建带 Delta Lake 支持的本地 SparkSession。
所有流水线脚本都通过 get_spark() 获取会话,保证配置一致。
"""
from __future__ import annotations

import os
import shutil

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def get_spark(app_name: str = "mining-ot-lakehouse", driver_memory: str = "8g",
              shuffle_partitions: int = 16,cores: int = 4) -> SparkSession:
    """
    创建本地模式的 SparkSession。
    - driver_memory: 本地模式下所有计算都在 driver 进程内,内存要给足
    - shuffle_partitions: 默认 200 对本地小集群太多,调小可显著提速
    """
    # 提前检查 Java,给出比 Spark 原生报错更友好的提示
    if shutil.which("java") is None and not os.environ.get("JAVA_HOME"):
        raise RuntimeError("Java not found. Install JDK 17 and make sure `java` is on PATH.")

    builder = (
        SparkSession.builder.appName(app_name)
        .master(f"local[{cores}]")                                   # 使用本机所有 CPU 核
        .config("spark.driver.memory", driver_memory)
        # 启用 Delta Lake 的 SQL 扩展和 catalog
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")          # 全程 UTC,避免时区歧义
        .config("spark.ui.showConsoleProgress", "true")      # 关闭控制台进度条,日志更干净
    )
    # 这个函数会自动补上 Delta 所需的 jar 包(首次运行会从 Maven 下载)
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
