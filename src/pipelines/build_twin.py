"""
第 5 步: 构建数字孪生(行为孪生)并写回 Gold 层。

流程:
  1. 从 Gold 读取小时级事实表(数据量很小,直接用 pandas 处理,不需要 Spark)
  2. 为每台设备、每个 tag 训练健康期望值模型(基线窗口)
  3. 计算残差、异常评分、健康指数、风险等级、告警事件、当前状态
  4. 写回 5 张 Gold 表(Delta 格式),随后由 load_sqlserver 载入 SQL Server

用法:
  uv run python -m src.pipelines.build_twin
"""
from __future__ import annotations

import argparse
import logging

import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from src import settings
from src.twin import model as twin

LOG = logging.getLogger("build_twin")


def read_gold(table: str) -> pd.DataFrame:
    """用 delta-rs 直接读取 Gold 的 Delta 表,返回 pandas DataFrame。"""
    return DeltaTable(str(settings.gold_path(table))).to_pyarrow_table().to_pandas()


def write_gold(df: pd.DataFrame, table: str, int_cols: list[str]) -> None:
    """
    把 DataFrame 写成 Gold Delta 表(整表覆盖)。
    - 整数列统一成 int32,和 SQL Server 的 INT 对应
    - 转成 pyarrow 时 NaN 会变成真正的 NULL(SQL Server 的 FLOAT 不接受 NaN,必须是 NULL)
    """
    df = df.copy()
    for col in int_cols:
        df[col] = df[col].astype("int32")
    write_deltalake(str(settings.gold_path(table)), pa.Table.from_pandas(df, preserve_index=False),
                    mode="overwrite", schema_mode="overwrite")
    LOG.info("gold.%s written | rows=%s", table, f"{len(df):,}")


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Build the digital twin (expected-value models, health index, alerts).")
    p.add_argument("--baseline-days", type=float, default=twin.TwinConfig.baseline_days)
    p.add_argument("--alert-z", type=float, default=twin.TwinConfig.alert_z)
    return p.parse_args()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = parse_args()
    cfg = twin.TwinConfig(baseline_days=args.baseline_days, alert_z=args.alert_z)

    # ---- 1. 读取 Gold 表并整理成"设备 × 小时"宽表 ----
    dim_tag = read_gold("dim_tag")
    dim_equipment = read_gold("dim_equipment")
    wide = twin.build_hourly_wide(read_gold("fact_tag_hourly"), dim_tag,
                                  read_gold("fact_equipment_hourly"), dim_equipment)
    wide = twin.mark_eligible(wide, cfg)
    LOG.info("Hourly rows=%s | eligible for scoring=%s", f"{len(wide):,}", f"{int(wide['is_eligible'].sum()):,}")

    # ---- 2. 训练期望值模型 ----
    params = twin.fit_baseline_models(wide, cfg)
    LOG.info("Models trained=%d | min R2=%.3f", len(params), params["r2"].min())

    # ---- 3. 评分 ----
    residuals = twin.score_residuals(wide, params, cfg)
    health = twin.build_equipment_health(wide, residuals, cfg)
    alerts = twin.build_alert_episodes(health, cfg)
    state = twin.build_current_state(health)

    # ---- 4. 补充 tag_key,整理列并写回 Gold ----
    residuals = residuals.merge(dim_tag[["tag_key", "equipment_key", "tag_name"]],
                                on=["equipment_key", "tag_name"], how="inner")
    residuals = residuals[["tag_key", "equipment_key", "hour_start_utc", "actual_value", "expected_value",
                           "residual", "z_score", "z_bad_smooth"]].round(4)
    params_out = params.assign(trained_at_utc=pd.Timestamp.now(tz="UTC").floor("s"))

    write_gold(params_out, "twin_model_params", ["equipment_key", "n_baseline"])
    write_gold(residuals, "fact_twin_residual_hourly", ["tag_key", "equipment_key"])
    write_gold(health, "fact_equipment_health_hourly", ["equipment_key", "site_key", "date_key"])
    write_gold(alerts, "fact_twin_alert", ["alert_id", "equipment_key", "site_key", "alert_hours"])
    write_gold(state, "twin_state_current", ["equipment_key", "site_key"])

    # ---- 5. 控制台摘要 ----
    uid = dim_equipment.set_index("equipment_key")["equipment_uid"]
    print("\n== Risk level distribution (scored hours) ==")
    print(health["risk_level"].value_counts(dropna=False).to_string())
    print("\n== Alert episodes ==")
    if alerts.empty:
        print("(none)")
    else:
        print(alerts.assign(equipment_uid=alerts["equipment_key"].map(uid))
              [["equipment_uid", "start_utc", "end_utc", "peak_score", "peak_risk_level", "top_tag_name",
                "alert_hours"]].to_string(index=False))
    print("\n== Current twin state ==")
    print(state.assign(equipment_uid=state["equipment_key"].map(uid))
          [["equipment_uid", "status", "health_index", "risk_level", "top_tag_name"]]
          .sort_values("equipment_uid").to_string(index=False))


if __name__ == "__main__":
    main()
