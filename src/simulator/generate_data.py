"""
合成矿山 OT(运营技术)遥测数据生成器。

输出内容(位于 --out-dir 下,默认 data/):
  raw/site=<SITE>/date=<YYYY-MM-DD>/<EQUIPMENT>.parquet
      长表格式遥测数据,模拟历史库/SCADA 导出的样子:
      raw_tag_name, event_ts, value, quality, ingest_ts, source_system
      其中刻意混入脏数据(见 config/assets.yaml 的 data_quality)。
  reference/source_tag_catalog.csv
      原始 tag 目录: 站点、原始 tag 名、原始单位、描述。
  ground_truth/*.csv
      故障、停机、数据质量事件的真实记录。流水线中绝对不能读取,
      只用于评估异常检测和数据质量规则的效果。

用法:
  uv run python -m src.simulator.generate_data --days 14 --interval-sec 10
"""
from __future__ import annotations

import argparse
import logging
import shutil
from pathlib import Path

import numpy as np
import pandas as pd
import yaml

LOG = logging.getLogger("simulator")

# 站点使用非标准单位时的换算函数,键为 (标准单位, 站点单位)
UNIT_CONVERTERS = {
    ("degC", "degF"): lambda x: x * 1.8 + 32.0,
    ("kPa", "psi"): lambda x: x * 0.1450377,
}


# -----------------------------------------------------------------------------
# 配置相关
# -----------------------------------------------------------------------------
def load_config(config_path: Path) -> dict:
    """读取 YAML 配置(资产层级、tag、故障定义)并返回字典。"""
    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def make_raw_tag_name(site_code: str, equip_id: str, tag_spec: dict, style: str) -> str:
    """按站点的命名风格生成原始 tag 名(每个站点的命名规则都不一样)。"""
    if style == "dot":
        return f"{site_code}.{equip_id}.{tag_spec['short']}"
    if style == "underscore":
        return f"{site_code}_{equip_id}_{tag_spec['long']}"
    if style == "slash":
        return f"{site_code.lower()}/{equip_id.lower()}/{tag_spec['short'].lower()}"
    raise ValueError(f"Unknown naming style: {style}")


# -----------------------------------------------------------------------------
# 设备行为: 负载曲线、停机、故障
# -----------------------------------------------------------------------------
def build_time_index(start_date: str, days: int, interval_sec: int) -> pd.DatetimeIndex:
    """生成所有设备共用的 UTC 时间网格。"""
    n_points = days * 86400 // interval_sec
    return pd.date_range(start=start_date, periods=n_points, freq=f"{interval_sec}s", tz="UTC")


def build_load_profile(ts: pd.DatetimeIndex, interval_sec: int, rng: np.random.Generator) -> np.ndarray:
    """
    返回每个时间点的负载系数,范围 [0.2, 1.0]。
    负载 = 基础水平 + 日周期正弦波(下午更忙) + 缓慢随机漂移。
    """
    n = len(ts)
    hour = ts.hour.to_numpy() + ts.minute.to_numpy() / 60.0 + ts.second.to_numpy() / 3600.0
    daily = 0.12 * np.sin(2 * np.pi * (hour - 8.0) / 24.0)
    # 对白噪声做指数平滑,得到缓慢变化的漂移(时间常数约 30 分钟)
    alpha = min(1.0, interval_sec / 1800.0)
    slow = pd.Series(rng.normal(size=n)).ewm(alpha=alpha).mean().to_numpy()
    slow = (slow - slow.mean()) / (slow.std() + 1e-9)  # 标准化为均值0、标准差1
    return np.clip(0.65 + daily + 0.10 * slow, 0.2, 1.0)


def plan_planned_downtime(ts: pd.DatetimeIndex, rng: np.random.Generator, prob_per_day: float = 0.3) -> list:
    """随机安排每次 1-3 小时的计划检修停机,返回 (start, end, reason) 列表。"""
    events = []
    first_day = ts[0].normalize()
    n_days = int(np.ceil((ts[-1] - first_day) / pd.Timedelta(days=1)))
    for d in range(n_days):
        if rng.random() < prob_per_day:
            start = first_day + pd.Timedelta(days=d) + pd.Timedelta(hours=float(rng.uniform(0, 21)))
            end = start + pd.Timedelta(hours=float(rng.uniform(1, 3)))
            events.append((start, end, "PLANNED"))
    return events


def plan_fault(equip_type: str, ts: pd.DatetimeIndex, rng: np.random.Generator,
               fault_prob: float, fault_defs: dict) -> dict | None:
    """
    决定该设备在模拟期内是否发生故障。
    时间线: 健康 -> onset(开始退化) -> failure(失效停机) -> repair_end(修复后恢复健康)
    """
    # 只保留适用于该设备类型的故障
    candidates = [name for name, d in fault_defs.items() if equip_type in d["applies_to"]]
    if not candidates or rng.random() >= fault_prob:
        return None
    total = ts[-1] - ts[0]
    onset = ts[0] + total * float(rng.uniform(0.2, 0.5))
    failure = onset + total * float(rng.uniform(0.2, 0.4))
    repair_end = failure + pd.Timedelta(hours=8)  # 失效后维修 8 小时
    return {
        "fault_type": str(rng.choice(candidates)),
        "onset": onset,
        "failure": failure,
        "repair_end": repair_end,
    }


def build_state_arrays(ts: pd.DatetimeIndex, planned: list, fault: dict | None):
    """
    把计划停机和故障时间线转成两个数组:
      running     : 布尔数组,计划停机或失效停机期间为 False
      degradation : 退化度 [0, 1],从 onset 到 failure 按二次曲线加速增长
    """
    down = np.zeros(len(ts), dtype=bool)
    for start, end, _ in planned:
        down |= (ts >= start) & (ts < end)

    degradation = np.zeros(len(ts))
    if fault is not None:
        # 失效到修复完成之间设备停机
        down |= (ts >= fault["failure"]) & (ts < fault["repair_end"])
        frac = (ts - fault["onset"]) / (fault["failure"] - fault["onset"])
        frac = np.clip(np.asarray(frac, dtype=float), 0.0, 1.0)
        # 失效之前退化度二次增长;失效之后(含修复后)归零
        degradation = np.where(ts < fault["failure"], frac ** 2, 0.0)
    return ~down, degradation


def generate_signals(type_cfg: dict, load: np.ndarray, running: np.ndarray, degradation: np.ndarray,
                     fault: dict | None, fault_defs: dict, interval_sec: int,
                     rng: np.random.Generator) -> dict:
    """
    计算一台设备所有 tag 的信号(标准单位):
      value = baseline + load_gain * load + fault_effect * degradation + noise
    设备停机时回落到 stopped_value(加极小噪声)。
    """
    n = len(load)
    effects = fault_defs[fault["fault_type"]]["effects"] if fault else {}
    signals = {}
    for tag_name, spec in type_cfg["tags"].items():
        fault_delta = effects.get(tag_name, 0.0)  # 该故障对此 tag 无影响时为 0
        running_val = (spec["baseline"] + spec["load_gain"] * load
                       + fault_delta * degradation + rng.normal(0, spec["noise_std"], n))
        stopped_val = spec["stopped_value"] + rng.normal(0, spec["noise_std"] * 0.1, n)
        values = np.where(running, running_val, stopped_val)
        if spec.get("thermal_lag", False):
            # 一阶滞后(约 10 分钟),让温度对负载变化的反应更慢、更真实
            alpha = min(1.0, interval_sec / 600.0)
            values = pd.Series(values).ewm(alpha=alpha).mean().to_numpy()
        signals[tag_name] = np.maximum(values, 0.0)  # 物理量不出现负值
    return signals


# -----------------------------------------------------------------------------
# 数据质量问题
# -----------------------------------------------------------------------------
def inject_stuck_sensor(values: np.ndarray, ts: pd.DatetimeIndex, interval_sec: int,
                        rng: np.random.Generator, prob: float):
    """以概率 prob 让信号冻结在某个值上 2-6 小时(传感器卡死,呈平直线)。"""
    if rng.random() >= prob:
        return values, None
    duration_pts = int(rng.uniform(2, 6) * 3600 / interval_sec)
    start_idx = int(rng.integers(0, max(1, len(values) - duration_pts)))
    end_idx = min(len(values), start_idx + duration_pts)
    out = values.copy()
    out[start_idx:end_idx] = out[start_idx]
    return out, (ts[start_idx], ts[end_idx - 1])


def apply_unit_override(values: np.ndarray, tag_spec: dict, site_cfg: dict):
    """换算成站点实际上报的单位(例如 THO 用华氏度),返回 (数值, 单位)。"""
    target = site_cfg.get("unit_overrides", {}).get(tag_spec["quantity"], tag_spec["unit"])
    if target == tag_spec["unit"]:
        return values, tag_spec["unit"]
    return UNIT_CONVERTERS[(tag_spec["unit"], target)](values), target


def inject_row_level_issues(df: pd.DataFrame, ts: pd.DatetimeIndex, site_cfg: dict, dq: dict,
                            rng: np.random.Generator, equipment_uid: str, dq_events: list) -> pd.DataFrame:
    """
    对一台设备的长表数据注入行级问题:
    网络中断、随机丢点、Bad/Questionable 质量、尖峰、重复、迟到乱序。
    """
    # 1) 网络中断: 时间窗口内,该设备所有 tag 的数据整体丢失
    keep = np.ones(len(df), dtype=bool)
    span = ts[-1] - ts[0]
    n_outages = rng.poisson(dq["outage_rate_per_day"] * span / pd.Timedelta(days=1))
    for _ in range(int(n_outages)):
        start = ts[0] + span * float(rng.uniform(0, 0.98))
        end = start + pd.Timedelta(minutes=float(rng.uniform(5, 30)))
        keep &= ~((df["event_ts"] >= start) & (df["event_ts"] < end)).to_numpy()
        dq_events.append({"equipment_uid": equipment_uid, "raw_tag_name": "*",
                          "event_type": "OUTAGE", "start_ts": start, "end_ts": end})

    # 2) 随机单行丢失
    keep &= rng.random(len(df)) >= dq["dropout_prob"]
    df = df.loc[keep].reset_index(drop=True)
    n = len(df)

    # 3) Bad / Questionable 质量标记;Bad 的值变成 NULL 或站点特定的哨兵值
    r = rng.random(n)
    bad = r < dq["bad_quality_prob"]
    questionable = (r >= dq["bad_quality_prob"]) & (r < dq["bad_quality_prob"] + dq["questionable_prob"])
    df.loc[questionable, "quality"] = "Questionable"
    df.loc[bad, "quality"] = "Bad"
    sentinel = site_cfg.get("bad_value_sentinel")
    df.loc[bad, "value"] = np.nan if sentinel is None else sentinel

    # 4) 尖峰: 数值异常但质量仍标 Good,必须靠规则识别
    spike = (rng.random(n) < dq["spike_prob"]) & ~bad
    df.loc[spike, "value"] = df.loc[spike, "value"] * rng.uniform(3, 6, size=int(spike.sum()))

    # 5) 重复送达: 随机抽一部分行再追加一份
    duplicates = df.loc[rng.random(n) < dq["duplicate_prob"]]
    df = pd.concat([df, duplicates], ignore_index=True)

    # 6) 摄入延迟: 正常 0.5-3 秒,迟到数据额外延迟 1-10 分钟,造成乱序
    m = len(df)
    delay_sec = rng.uniform(0.5, 3.0, size=m)
    late = rng.random(m) < dq["late_arrival_prob"]
    delay_sec[late] += rng.uniform(60, 600, size=int(late.sum()))
    df["ingest_ts"] = df["event_ts"] + pd.to_timedelta(delay_sec, unit="s")

    # 按到达顺序排序,迟到的行自然排在后面
    return df.sort_values("ingest_ts").reset_index(drop=True)


# -----------------------------------------------------------------------------
# 输出
# -----------------------------------------------------------------------------
def write_equipment_partitions(df: pd.DataFrame, out_dir: Path, site_code: str,
                               equip_id: str, source_system: str) -> int:
    """
    按 (站点, 日期, 设备) 各写一个 Parquet 文件,模拟数据落地区。
    站点和日期放在目录名里(Hive 风格分区),Spark 可以自动识别。
    时间戳统一写成 UTC 微秒精度,以获得最好的 Spark 兼容性。
    """
    df = df.assign(source_system=source_system)
    for day, part in df.groupby(df["event_ts"].dt.strftime("%Y-%m-%d")):
        target = out_dir / "raw" / f"site={site_code}" / f"date={day}"
        target.mkdir(parents=True, exist_ok=True)
        part.to_parquet(target / f"{equip_id}.parquet", engine="pyarrow", index=False,
                        compression="snappy", coerce_timestamps="us",
                        allow_truncated_timestamps=True)
    return len(df)


def reset_output_dirs(out_dir: Path) -> None:
    """删除上次生成的目录(只删本脚本负责的三个子目录),保证每次运行结果干净。"""
    for sub in ("raw", "reference", "ground_truth"):
        shutil.rmtree(out_dir / sub, ignore_errors=True)
    (out_dir / "reference").mkdir(parents=True, exist_ok=True)
    (out_dir / "ground_truth").mkdir(parents=True, exist_ok=True)


# -----------------------------------------------------------------------------
# 主流程
# -----------------------------------------------------------------------------
def parse_args() -> argparse.Namespace:
    """解析命令行参数。"""
    p = argparse.ArgumentParser(description="Generate synthetic mining OT telemetry.")
    p.add_argument("--config", default="config/assets.yaml")
    p.add_argument("--out-dir", default="data")
    p.add_argument("--start-date", default="2026-01-01")
    p.add_argument("--days", type=int, default=14)
    p.add_argument("--interval-sec", type=int, default=10, help="Sampling interval in seconds")
    p.add_argument("--fault-prob", type=float, default=0.45, help="Probability an equipment develops a fault")
    p.add_argument("--seed", type=int, default=42)
    return p.parse_args()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = parse_args()
    cfg = load_config(Path(args.config))
    out_dir = Path(args.out_dir)
    reset_output_dirs(out_dir)

    ts = build_time_index(args.start_date, args.days, args.interval_sec)
    LOG.info("Time grid: %d points per tag (%s -> %s)", len(ts), ts[0], ts[-1])

    fault_events, downtime_events, dq_events, catalog_rows = [], [], [], []
    total_rows, equip_counter = 0, 0

    for site_code, site_cfg in cfg["sites"].items():
        for equip in site_cfg["equipment"]:
            uid = f"{site_code}-{equip['id']}"
            # 每台设备一个独立且可复现的随机数流(seed 相同则结果相同)
            rng = np.random.default_rng([args.seed, equip_counter])
            equip_counter += 1
            type_cfg = cfg["equipment_types"][equip["type"]]

            # --- 1. 设备行为: 负载、停机、故障 ---
            load = build_load_profile(ts, args.interval_sec, rng)
            planned = plan_planned_downtime(ts, rng)
            fault = plan_fault(equip["type"], ts, rng, args.fault_prob, cfg["fault_definitions"])
            running, degradation = build_state_arrays(ts, planned, fault)

            # --- 2. 生成标准单位下的信号 ---
            signals = generate_signals(type_cfg, load, running, degradation, fault,
                                       cfg["fault_definitions"], args.interval_sec, rng)

            # --- 3. 逐 tag 处理: 传感器卡死、站点单位、站点 tag 名,汇总成长表 ---
            frames = []
            for tag_name, values in signals.items():
                spec = type_cfg["tags"][tag_name]
                values, stuck = inject_stuck_sensor(values, ts, args.interval_sec, rng,
                                                    cfg["data_quality"]["stuck_sensor_prob_per_tag"])
                values, raw_unit = apply_unit_override(values, spec, site_cfg)
                raw_tag = make_raw_tag_name(site_code, equip["id"], spec, site_cfg["naming_style"])
                if stuck is not None:
                    dq_events.append({"equipment_uid": uid, "raw_tag_name": raw_tag,
                                      "event_type": "STUCK_SENSOR", "start_ts": stuck[0], "end_ts": stuck[1]})
                catalog_rows.append({"site_code": site_code, "source_system": site_cfg["source_system"],
                                     "raw_tag_name": raw_tag, "raw_unit": raw_unit,
                                     "raw_description": f"{equip['name']} - {spec['long']}"})
                frames.append(pd.DataFrame({"raw_tag_name": raw_tag, "event_ts": ts,
                                            "value": values, "quality": "Good"}))
            df = pd.concat(frames, ignore_index=True)

            # --- 4. 注入行级数据问题,然后写盘 ---
            df = inject_row_level_issues(df, ts, site_cfg, cfg["data_quality"], rng, uid, dq_events)
            total_rows += write_equipment_partitions(df, out_dir, site_code, equip["id"],
                                                     site_cfg["source_system"])

            # --- 5. 记录 ground truth(真实故障与停机) ---
            if fault is not None:
                fault_events.append({"equipment_uid": uid, "equipment_type": equip["type"], **fault})
                downtime_events.append({"equipment_uid": uid, "reason": "UNPLANNED_FAILURE",
                                        "start_ts": fault["failure"], "end_ts": fault["repair_end"]})
            for start, end, reason in planned:
                downtime_events.append({"equipment_uid": uid, "reason": reason,
                                        "start_ts": start, "end_ts": end})
            LOG.info("%s (%s) done | fault=%s", uid, equip["type"], fault["fault_type"] if fault else "none")

    pd.DataFrame(catalog_rows).to_csv(out_dir / "reference" / "source_tag_catalog.csv", index=False)
    pd.DataFrame(fault_events).to_csv(out_dir / "ground_truth" / "fault_events.csv", index=False)
    pd.DataFrame(downtime_events).to_csv(out_dir / "ground_truth" / "downtime_events.csv", index=False)
    pd.DataFrame(dq_events).to_csv(out_dir / "ground_truth" / "dq_events.csv", index=False)
    LOG.info("Finished. Total raw rows written: %s | tags: %d | faults: %d",
             f"{total_rows:,}", len(catalog_rows), len(fault_events))


if __name__ == "__main__":
    main()
