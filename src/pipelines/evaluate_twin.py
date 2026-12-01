"""
评估数字孪生的预警效果: 与 ground truth(模拟器记录的真实故障)和传统固定阈值报警对比。
注意: 这里读取 ground truth 仅用于评估,孪生流水线本身从不读取它。

指标:
  - 检出率: 有多少次真实故障在失效前被孪生提前预警
  - 提前量(lead time): 首次告警到真实失效之间的小时数
  - 误报: 健康设备上的告警小时数,以及故障设备在退化开始之前的告警小时数
  - 对照组: 固定阈值(振动 >= 7.1 mm/s 或轴承温度 >= 85 °C)报警的提前量

用法:
  uv run python -m src.pipelines.evaluate_twin
"""
from __future__ import annotations

import logging

import pandas as pd
from deltalake import DeltaTable

from src import settings
from src.twin import model as twin

LOG = logging.getLogger("evaluate_twin")


def read_gold(table: str) -> pd.DataFrame:
    return DeltaTable(str(settings.gold_path(table))).to_pyarrow_table().to_pandas()


def first_static_alert(wide: pd.DataFrame, uid: str, until: pd.Timestamp):
    """固定阈值报警: 失效前小时均值首次超过任一固定限值的时间,没有则返回 None。"""
    w = wide[(wide["equipment_uid"] == uid) & (wide["hour_start_utc"] <= until)]
    hits = []
    for tag, limit in twin.STATIC_LIMITS.items():
        if tag in w.columns:
            hit = w.loc[w[tag] >= limit, "hour_start_utc"].min()
            if pd.notna(hit):
                hits.append(hit)
    return min(hits) if hits else None


def lead_hours(failure: pd.Timestamp, alert_time) -> float | None:
    """首次告警到真实失效之间的小时数;没有告警返回 None。"""
    if alert_time is None or pd.isna(alert_time):
        return None
    return round((failure - alert_time).total_seconds() / 3600.0, 1)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    cfg = twin.TwinConfig()
    dim_equipment = read_gold("dim_equipment")
    uid = dim_equipment.set_index("equipment_key")["equipment_uid"]

    wide = twin.build_hourly_wide(read_gold("fact_tag_hourly"), read_gold("dim_tag"),
                                  read_gold("fact_equipment_hourly"), dim_equipment)
    health = read_gold("fact_equipment_health_hourly")
    health["equipment_uid"] = health["equipment_key"].map(uid)

    truth = pd.read_csv(settings.GROUND_TRUTH_DIR / "fault_events.csv")
    for col in ("onset", "failure", "repair_end"):
        truth[col] = pd.to_datetime(truth[col], utc=True)

    rows = []
    for r in truth.itertuples(index=False):
        h = health[health["equipment_uid"] == r.equipment_uid]
        twin_alert = h.loc[(h["anomaly_score"] >= cfg.alert_z) & (h["hour_start_utc"] <= r.failure),
                           "hour_start_utc"].min()
        static_alert = first_static_alert(wide, r.equipment_uid, r.failure)
        rows.append({"equipment_uid": r.equipment_uid, "fault_type": r.fault_type,
                     "onset": r.onset.floor("s"), "failure": r.failure.floor("s"),
                     "twin_alert": twin_alert, "twin_lead_h": lead_hours(r.failure, twin_alert),
                     "static_alert": static_alert, "static_lead_h": lead_hours(r.failure, static_alert)})
    result = pd.DataFrame(rows)

    print("\n== 1. Per-fault detection (lead time = hours between first alert and real failure) ==")
    print(result.to_string(index=False))

    print(f"\nTwin detected {result['twin_lead_h'].notna().sum()}/{len(result)} faults "
          f"| median lead = {result['twin_lead_h'].median()} h")
    print(f"Static thresholds detected {result['static_lead_h'].notna().sum()}/{len(result)} faults "
          f"| median lead = {result['static_lead_h'].median()} h")

    print("\n== 2. False alarms ==")
    onset_by_uid = truth.set_index("equipment_uid")["onset"]
    false_hours = []
    for equipment_uid, h in health.groupby("equipment_uid"):
        hot = h[h["anomaly_score"] >= cfg.alert_z]
        if equipment_uid in onset_by_uid.index:
            hot = hot[hot["hour_start_utc"] < onset_by_uid[equipment_uid]]   # 故障设备: 只统计退化开始之前
        if len(hot):
            false_hours.append((equipment_uid, len(hot)))
    print(f"Equipment with false-alarm hours: {false_hours if false_hours else 'none'}")

    out_dir = settings.DATA_DIR / "reports"
    out_dir.mkdir(parents=True, exist_ok=True)
    result.to_csv(out_dir / "twin_evaluation.csv", index=False)
    LOG.info("Saved %s", out_dir / "twin_evaluation.csv")


if __name__ == "__main__":
    main()
