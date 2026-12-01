"""
把 Gold 层 Delta 表载入 SQL Server(通过 JDBC)。

做法: 表已由 sql/01_create_gold_tables.sql 建好(含类型和主键),
这里用 overwrite + truncate 模式: 先 TRUNCATE 再插入,保留表结构。
载入后回读行数,与 Delta 表核对。

用法:
  uv run python -m src.pipelines.load_sqlserver
"""
from __future__ import annotations

import logging

from pyspark.sql import SparkSession

from src import settings
from src.common.spark_session import get_spark

LOG = logging.getLogger("load_sqlserver")

# SQL Server 的 JDBC 驱动,首次运行会从 Maven 下载
JDBC_PACKAGE = "com.microsoft.sqlserver:mssql-jdbc:12.8.1.jre11"


def jdbc_options() -> dict:
    """JDBC 连接参数。本地开发用 trustServerCertificate 跳过自签名证书校验,生产环境不应这样做。"""
    url = (f"jdbc:sqlserver://{settings.MSSQL_HOST}:{settings.MSSQL_PORT};"
           f"databaseName={settings.MSSQL_DB};encrypt=true;trustServerCertificate=true")
    return {
        "url": url,
        "user": settings.MSSQL_USER,
        "password": settings.get_mssql_password(),
        "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
    }


def load_table(spark: SparkSession, table: str, opts: dict) -> None:
    """载入一张表并核对行数。行数不一致时直接报错。"""
    df = spark.read.format("delta").load(str(settings.gold_path(table)))
    expected = df.count()

    (df.write.format("jdbc").options(**opts)
       .option("dbtable", f"gold.{table}")
       .option("truncate", "true")        # 保留表结构,只清空数据
       .option("batchsize", "5000")
       .mode("overwrite").save())

    actual = (spark.read.format("jdbc").options(**opts)
              .option("dbtable", f"gold.{table}").load().count())
    LOG.info("gold.%s loaded | delta_rows=%s sqlserver_rows=%s", table, f"{expected:,}", f"{actual:,}")
    if expected != actual:
        raise RuntimeError(f"Row count mismatch for gold.{table}: {expected} vs {actual}")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    spark = get_spark("load-sqlserver", driver_memory="4g", shuffle_partitions=8, cores=2,
                      extra_packages=[JDBC_PACKAGE])
    try:
        opts = jdbc_options()
        for table in settings.GOLD_TABLES + settings.TWIN_TABLES:
            load_table(spark, table, opts)
        LOG.info("All Gold tables loaded into SQL Server database '%s'", settings.MSSQL_DB)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
