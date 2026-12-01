"""
构建参考数据(主数据):
  1. ref_asset   : 标准资产层级(Enterprise > Site > Area > Equipment),类似 PI AF 的资产框架
  2. ref_tag_map : 原始 tag 名 -> 标准 tag 的映射,含单位换算系数和物理合理范围

映射思路: 解析原始 tag 名(按各站点命名规则)得到设备 ID 和信号代码,
再对照 assets.yaml 找到标准 tag。映射不完整时直接报错,
因为"有数据却对不上资产"是数据治理里最严重的问题之一。

用法:
  uv run python -m src.pipelines.build_reference
"""
from __future__ import annotations

import logging
import re

import pandas as pd
import yaml
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from src import settings
from src.common.spark_session import get_spark

LOG = logging.getLogger("reference")

# 各命名风格对应的解析正则。分组: equip=设备ID, code=信号代码(缩写或全称)
TAG_PATTERNS = {
    "dot": re.compile(r"^[A-Z]{3}\.(?P<equip>[A-Z]{3}\d{2})\.(?P<code>[A-Z]+)$"),
    "underscore": re.compile(r"^[A-Z]{3}_(?P<equip>[A-Z]{3}\d{2})_(?P<code>[A-Za-z]+)$"),
    "slash": re.compile(r"^[a-z]{3}/(?P<equip>[a-z]{3}\d{2})/(?P<code>[a-z]+)$"),
}

# 单位换算表: (原始单位, 标准单位) -> (scale, offset),标准值 = 原始值 * scale + offset
UNIT_CONVERSIONS = {
    ("degF", "degC"): (5.0 / 9.0, -32.0 * 5.0 / 9.0),
    ("psi", "kPa"): (6.894757293168361, 0.0),
}

ASSET_SCHEMA = StructType([
    StructField("equipment_uid", StringType(), False),
    StructField("enterprise_code", StringType(), False),
    StructField("site_code", StringType(), False),
    StructField("site_name", StringType(), True),
    StructField("area_code", StringType(), True),
    StructField("area_name", StringType(), True),
    StructField("equipment_id", StringType(), False),
    StructField("equipment_type", StringType(), False),
    StructField("equipment_name", StringType(), True),
    StructField("hierarchy_path", StringType(), False),
])

TAG_MAP_SCHEMA = StructType([
    StructField("site_code", StringType(), False),
    StructField("raw_tag_name", StringType(), False),
    StructField("tag_uid", StringType(), False),
    StructField("equipment_uid", StringType(), False),
    StructField("tag_name", StringType(), False),
    StructField("quantity", StringType(), False),
    StructField("canonical_unit", StringType(), False),
    StructField("raw_unit", StringType(), False),
    StructField("conv_scale", DoubleType(), False),
    StructField("conv_offset", DoubleType(), False),
    StructField("valid_min", DoubleType(), False),
    StructField("valid_max", DoubleType(), False),
])


def get_conversion(raw_unit: str, canonical_unit: str) -> tuple[float, float]:
    """返回 (scale, offset);单位相同则为恒等变换,找不到换算规则则报错。"""
    if raw_unit == canonical_unit:
        return 1.0, 0.0
    if (raw_unit, canonical_unit) not in UNIT_CONVERSIONS:
        raise KeyError(f"No unit conversion defined for {raw_unit} -> {canonical_unit}")
    return UNIT_CONVERSIONS[(raw_unit, canonical_unit)]


def build_asset_rows(cfg: dict) -> list[tuple]:
    """把 assets.yaml 的层级展开成资产表的行,每台设备一行。"""
    rows = []
    enterprise_code = cfg["enterprise"]["code"]
    for site_code, site_cfg in cfg["sites"].items():
        for equip in site_cfg["equipment"]:
            area = site_cfg["areas"][equip["area"]]
            rows.append((
                f"{site_code}-{equip['id']}", enterprise_code, site_code, site_cfg["name"],
                equip["area"], area["name"], equip["id"], equip["type"], equip["name"],
                f"{enterprise_code}/{site_code}/{equip['area']}/{equip['id']}",
            ))
    return rows


def build_tag_map_rows(cfg: dict, catalog_rows: list[dict], valid_ranges: dict) -> list[tuple]:
    """解析每个原始 tag,映射到标准 tag。任何一个映射失败,汇总后统一报错。"""
    rows, errors = [], []
    for rec in catalog_rows:
        site_code, raw_tag = rec["site_code"], rec["raw_tag_name"]
        site_cfg = cfg["sites"][site_code]

        match = TAG_PATTERNS[site_cfg["naming_style"]].match(raw_tag)
        if not match:
            errors.append(f"[pattern mismatch] {site_code}: {raw_tag}")
            continue

        equip_id = match.group("equip").upper()
        code = match.group("code").lower()
        equip = next((e for e in site_cfg["equipment"] if e["id"] == equip_id), None)
        if equip is None:
            errors.append(f"[unknown equipment] {site_code}: {raw_tag}")
            continue

        tags_cfg = cfg["equipment_types"][equip["type"]]["tags"]
        tag_name = next((name for name, spec in tags_cfg.items()
                         if code in (spec["short"].lower(), spec["long"].lower())), None)
        if tag_name is None:
            errors.append(f"[unknown signal] {site_code}: {raw_tag}")
            continue

        spec = tags_cfg[tag_name]
        scale, offset = get_conversion(rec["raw_unit"], spec["unit"])
        vmin, vmax = valid_ranges[equip["type"]][tag_name]
        equipment_uid = f"{site_code}-{equip_id}"
        rows.append((site_code, raw_tag, f"{equipment_uid}.{tag_name}", equipment_uid, tag_name,
                     spec["quantity"], spec["unit"], rec["raw_unit"],
                     float(scale), float(offset), float(vmin), float(vmax)))

    if errors:
        raise ValueError("Tag mapping failed:\n" + "\n".join(errors))
    return rows


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    with open(settings.CONFIG_DIR / "assets.yaml", "r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    with open(settings.CONFIG_DIR / "dq_rules.yaml", "r", encoding="utf-8") as f:
        rules = yaml.safe_load(f)

    spark = get_spark("build-reference", driver_memory="4g")
    try:
        # 1) 资产层级表
        asset_rows = build_asset_rows(cfg)
        (spark.createDataFrame(asset_rows, ASSET_SCHEMA).write.format("delta")
              .mode("overwrite").option("overwriteSchema", "true").save(str(settings.SILVER_REF_ASSET_PATH)))
        LOG.info("ref_asset written | equipment=%d", len(asset_rows))

        # 2) tag 映射表: 以 Bronze 里的原始 tag 目录为输入
        catalog_rows = [r.asDict() for r in
                        spark.read.format("delta").load(str(settings.BRONZE_TAG_CATALOG_PATH)).collect()]
        tag_rows = build_tag_map_rows(cfg, catalog_rows, rules["valid_ranges"])

        # 覆盖率检查: 目录里每个原始 tag 都必须有且仅有一条映射
        assert len(tag_rows) == len(catalog_rows), "Mapping coverage is not 100%"
        assert len({(r[0], r[1]) for r in tag_rows}) == len(tag_rows), "Duplicate raw tag mapping"

        (spark.createDataFrame(tag_rows, TAG_MAP_SCHEMA).write.format("delta")
              .mode("overwrite").option("overwriteSchema", "true").save(str(settings.SILVER_REF_TAG_PATH)))
        LOG.info("ref_tag_map written | tags=%d (coverage 100%%)", len(tag_rows))

        # 3) 同时导出 CSV,方便人工审阅映射结果(也可作为治理文档的素材)
        out_csv = settings.REFERENCE_DIR / "tag_mapping.csv"
        pd.DataFrame(tag_rows, columns=[f.name for f in TAG_MAP_SCHEMA.fields]).to_csv(out_csv, index=False)
        LOG.info("Mapping exported to %s", out_csv)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
