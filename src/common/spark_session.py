"""
统一创建带 Delta Lake 支持的本地 SparkSession。
所有流水线脚本都通过 get_spark() 获取会话,保证配置一致。
"""
from __future__ import annotations

import os
import shutil


from pyspark.sql import SparkSession


def get_spark(app_name: str = "mining-ot-lakehouse", driver_memory: str = "8g",
              shuffle_partitions: int = 16, cores: int = 4,
              extra_packages: list[str] | None = None) -> SparkSession:
    """
    创建本地模式的 SparkSession。
    - driver_memory: 本地模式下所有计算都在 driver 进程内,内存要给足
    - shuffle_partitions: 默认 200 对本地小集群太多,调小可显著提速
    - cores: 并行核数。窗口运算很吃内存,不要默认占满所有核
    - extra_packages: 额外的 Maven 依赖,例如 SQL Server 的 JDBC 驱动
    """
    # 提前检查 Java,给出比 Spark 原生报错更友好的提示
    if shutil.which("java") is None and not os.environ.get("JAVA_HOME"):
        raise RuntimeError("Java not found. Install JDK 17 and make sure `java` is on PATH.")

    # 延迟导入: Databricks 上不需要 delta 的 pip 辅助函数,放在函数里可以让其他模块在云端安全地 import 本文件
    from delta import configure_spark_with_delta_pip


    builder = (
        SparkSession.builder.appName(app_name)
        .master(f"local[{cores}]")                            # 限制并行核数,控制峰值内存
        .config("spark.driver.memory", driver_memory)
        # JVM 默认时区固定为 UTC: JDBC 写入时间戳走的是 JVM 时区,不固定会造成时间偏移
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
        # 启用 Delta Lake 的 SQL 扩展和 catalog
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")          # 全程 UTC,避免时区歧义
        .config("spark.ui.showConsoleProgress", "true")       # 开启控制台进度条
    )
    # 自动补上 Delta 所需的 jar(首次运行会从 Maven 下载),并合并额外依赖
    spark = configure_spark_with_delta_pip(builder, extra_packages=extra_packages).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark