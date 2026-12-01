"""项目路径与常量的集中定义,避免在各脚本里到处写死路径。"""
from pathlib import Path
import os

# src/settings.py -> parents[0] 是 src,parents[1] 是项目根目录
PROJECT_ROOT = Path(__file__).resolve().parents[1]

DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"                  # 模拟器输出的落地区
REFERENCE_DIR = DATA_DIR / "reference"      # 参考数据(原始 tag 目录)

LAKE_DIR = DATA_DIR / "lakehouse"           # 湖仓根目录
BRONZE_TELEMETRY_PATH = LAKE_DIR / "bronze" / "telemetry"
BRONZE_TAG_CATALOG_PATH = LAKE_DIR / "bronze" / "source_tag_catalog"
CHECKPOINT_DIR = LAKE_DIR / "_checkpoints"  # 流式摄入的检查点,记录已处理的文件

# ---- Step 3: Silver layer ----
CONFIG_DIR = PROJECT_ROOT / "config"
GROUND_TRUTH_DIR = DATA_DIR / "ground_truth"

SILVER_DIR = LAKE_DIR / "silver"
SILVER_REF_ASSET_PATH = SILVER_DIR / "ref_asset"                  # 标准资产层级
SILVER_REF_TAG_PATH = SILVER_DIR / "ref_tag_map"                  # 原始 tag -> 标准 tag 映射
SILVER_TELEMETRY_PATH = SILVER_DIR / "telemetry"                  # 清洗后的遥测数据
SILVER_QUARANTINE_PATH = SILVER_DIR / "telemetry_quarantine"      # 无法映射的数据(隔离区)
SILVER_DQ_SUMMARY_PATH = SILVER_DIR / "dq_daily_summary"          # 每日数据质量汇总
SILVER_STAGE_PATH = SILVER_DIR / "_stage_telemetry"   # 阶段 A 的中间结果

# ---- Step 4: Gold layer + SQL Server ----
GOLD_DIR = LAKE_DIR / "gold"
SQL_DIR = PROJECT_ROOT / "sql"

# 载入 SQL Server 的表清单(维度表在前,事实表在后)
GOLD_TABLES = [
    "dim_site", "dim_equipment", "dim_tag", "dim_date", "dim_shift",
    "fact_tag_hourly", "fact_equipment_hourly", "fact_equipment_shift", "fact_dq_daily",
]


def gold_path(table_name: str) -> Path:
    """返回某张 Gold 表的 Delta 路径。"""
    return GOLD_DIR / table_name


MSSQL_HOST = "localhost"
MSSQL_PORT = 1433
MSSQL_DB = "ot_dwh"
MSSQL_USER = "sa"


def get_mssql_password() -> str:
    """优先读环境变量,否则从项目根目录的 .env 文件解析 MSSQL_SA_PASSWORD。"""
    if os.environ.get("MSSQL_SA_PASSWORD"):
        return os.environ["MSSQL_SA_PASSWORD"]
    env_file = PROJECT_ROOT / ".env"
    if env_file.exists():
        for line in env_file.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line.startswith("MSSQL_SA_PASSWORD="):
                return line.split("=", 1)[1].strip().strip('"').strip("'")
    raise RuntimeError("MSSQL_SA_PASSWORD not found in environment or .env")

# ---- Step 5: digital twin ----
TWIN_TABLES = [
    "twin_model_params", "fact_equipment_health_hourly", "fact_twin_residual_hourly",
    "fact_twin_alert", "twin_state_current",
]

