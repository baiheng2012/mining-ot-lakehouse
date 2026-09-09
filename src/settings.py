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
