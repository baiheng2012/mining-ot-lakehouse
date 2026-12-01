"""项目路径与常量的集中定义,避免在各脚本里到处写死路径。"""
from pathlib import Path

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
