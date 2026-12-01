"""
数字孪生核心逻辑(行为孪生): 纯 pandas / numpy 实现,不依赖 Spark 和任何文件读写,方便单元测试。

思路:
  1. 为每台设备、每个监测 tag 学习"健康时的期望值模型": expected = a + b * load
     (load 是设备的负载 tag,例如电机电流)。模型只用基线窗口(设备刚投运的那几天)训练。
  2. 之后每个小时: residual = actual - expected,再除以基线噪声得到 z 分数。
  3. 按"恶化方向"取符号(振动升高是坏事,流量下降也是坏事),滚动中位数平滑,
     取所有 tag 的最大值作为设备的异常评分,再映射成 0-100 的健康指数和风险等级。
"""
from __future__ import annotations

import logging
from dataclasses import dataclass

import numpy as np
import pandas as pd

LOG = logging.getLogger("twin")

# 每种设备类型的"负载 tag": 用它代表设备当前的工作强度
LOAD_TAG_BY_TYPE = {"PUMP": "MOTOR_CURRENT", "FAN": "MOTOR_CURRENT", "CRUSHER": "MOTOR_POWER"}

# 被监测的 tag 以及"恶化方向": +1 表示数值高于期望是坏事,-1 表示低于期望是坏事
BAD_DIRECTION = {
    "VIBRATION": 1.0, "BEARING_TEMP": 1.0,
    "DISCHARGE_PRESSURE": -1.0, "FLOW": -1.0, "AIRFLOW": -1.0, "OIL_PRESSURE": -1.0,
}

# 传统的固定阈值报警(用于和孪生方法对比;数值为示意用的常见工程经验值)
STATIC_LIMITS = {"VIBRATION": 7.1, "BEARING_TEMP": 85.0}

RISK_ORDER = ["HEALTHY", "WATCH", "WARNING", "CRITICAL"]


@dataclass(frozen=True)
class TwinConfig:
    """孪生模型的全部可调参数,集中在这里,方便记录和复现。"""
    baseline_days: float = 2.0           # 用数据开头多少天作为"健康基线"
    min_baseline_points: int = 24        # 基线里至少要有多少个有效小时才能建模
    min_availability_pct: float = 99.0   # 一个小时内设备必须几乎全程运行才参与评分
    min_coverage_pct: float = 80.0       # 负载 tag 的数据覆盖率下限
    rel_sigma_floor: float = 0.05        # 噪声下限 = 基线均值的 5%(给模型误差留余量,防止过度敏感)
    smoothing_hours: int = 6             # 滚动中位数窗口(按有效小时计)
    min_smoothing_points: int = 3
    watch_z: float = 3.0                 # 风险等级阈值(z 分数)
    warning_z: float = 6.0
    critical_z: float = 10.0
    alert_z: float = 6.0                 # 达到该分数就产生告警
    alert_gap_hours: float = 24.0        # 两次告警间隔超过该小时数视为新的告警事件


# -----------------------------------------------------------------------------
# 1. 数据准备
# -----------------------------------------------------------------------------
def build_hourly_wide(tag_hourly: pd.DataFrame, dim_tag: pd.DataFrame,
                      equip_hourly: pd.DataFrame, dim_equipment: pd.DataFrame) -> pd.DataFrame:
    """
    把 Gold 的小时级事实表整理成"设备 × 小时"的宽表: 每个 tag 一列(列名为标准 tag 名)。
    同时带上该小时的设备可用率和数据覆盖率,用来判断这个小时是否适合评分。
    """
    long = tag_hourly[["tag_key", "equipment_key", "hour_start_utc", "avg_value"]].merge(
        dim_tag[["tag_key", "tag_name"]], on="tag_key", how="inner")
    wide = long.pivot_table(index=["equipment_key", "hour_start_utc"], columns="tag_name",
                            values="avg_value", aggfunc="mean").reset_index()
    wide.columns.name = None
    context = equip_hourly[["equipment_key", "site_key", "date_key", "hour_start_utc", "hour_start_local",
                            "availability_pct", "data_coverage_pct"]]
    wide = wide.merge(context, on=["equipment_key", "hour_start_utc"], how="inner")
    wide = wide.merge(dim_equipment[["equipment_key", "equipment_uid", "equipment_type"]],
                      on="equipment_key", how="inner")
    return wide.sort_values(["equipment_key", "hour_start_utc"]).reset_index(drop=True)


def mark_eligible(wide: pd.DataFrame, cfg: TwinConfig) -> pd.DataFrame:
    """
    标记哪些小时可以参与评分(eligible):
      - 本小时设备几乎全程运行,且数据覆盖足够
      - 上一个整点小时也在运行(排除"刚启动的暖机小时": 温度还在爬升,和期望值天然有偏差)
    """
    wide = wide.copy()
    ok = (wide["availability_pct"] >= cfg.min_availability_pct) & (wide["data_coverage_pct"] >= cfg.min_coverage_pct)
    grouped = wide.assign(_ok=ok).groupby("equipment_key")
    prev_ok = grouped["_ok"].shift(1, fill_value=False).astype(bool)
    prev_time = grouped["hour_start_utc"].shift(1)
    is_consecutive = (wide["hour_start_utc"] - prev_time) == pd.Timedelta(hours=1)
    wide["is_eligible"] = (ok & prev_ok & is_consecutive).to_numpy()
    return wide


# -----------------------------------------------------------------------------
# 2. 训练: 每台设备每个 tag 拟合健康期望值模型
# -----------------------------------------------------------------------------
def fit_baseline_models(wide: pd.DataFrame, cfg: TwinConfig) -> pd.DataFrame:
    """
    对每台设备的每个监测 tag,在基线窗口内拟合 expected = intercept + slope * load。
    返回参数表(一行一个 设备-tag 模型),含噪声估计和拟合优度 R²。
    """
    rows = []
    for equipment_key, equip_df in wide.groupby("equipment_key"):
        equipment_type = equip_df["equipment_type"].iloc[0]
        load_tag = LOAD_TAG_BY_TYPE[equipment_type]
        start = equip_df["hour_start_utc"].min()
        baseline = equip_df[equip_df["is_eligible"]
                            & (equip_df["hour_start_utc"] < start + pd.Timedelta(days=cfg.baseline_days))]
        targets = [t for t in BAD_DIRECTION if t in equip_df.columns and t != load_tag
                   and equip_df[t].notna().any()]
        for tag in targets:
            data = baseline[[load_tag, tag]].dropna()
            if len(data) < cfg.min_baseline_points or data[load_tag].nunique() < 3:
                LOG.warning("Skip %s.%s: only %d baseline points", equip_df["equipment_uid"].iloc[0], tag, len(data))
                continue
            slope, intercept = np.polyfit(data[load_tag], data[tag], 1)
            resid = data[tag] - (intercept + slope * data[load_tag])
            sigma = float(resid.std(ddof=2))
            # 噪声下限: 小时均值的统计噪声很小,但真实设备还有模型误差,所以给一个相对下限
            sigma_eff = max(sigma, cfg.rel_sigma_floor * abs(float(data[tag].mean())), 1e-9)
            total_var = float(data[tag].var())
            rows.append({
                "equipment_key": int(equipment_key),
                "equipment_uid": equip_df["equipment_uid"].iloc[0],
                "tag_name": tag, "load_tag_name": load_tag,
                "intercept": float(intercept), "slope": float(slope),
                "sigma_resid": sigma, "sigma_eff": sigma_eff,
                "r2": float(1.0 - resid.var() / total_var) if total_var > 0 else np.nan,
                "n_baseline": int(len(data)),
                "load_min": float(data[load_tag].min()), "load_max": float(data[load_tag].max()),
                "baseline_start_utc": baseline["hour_start_utc"].min(),
                "baseline_end_utc": baseline["hour_start_utc"].max(),
            })
    return pd.DataFrame(rows)


# -----------------------------------------------------------------------------
# 3. 评分: 残差 -> z 分数 -> 异常评分 -> 健康指数
# -----------------------------------------------------------------------------
def score_residuals(wide: pd.DataFrame, params: pd.DataFrame, cfg: TwinConfig) -> pd.DataFrame:
    """
    对所有有效小时计算期望值、残差、z 分数,并按"恶化方向"做滚动中位数平滑。
    返回长表: 设备 × tag × 小时。
    """
    pieces = []
    eligible = wide[wide["is_eligible"]]
    for p in params.itertuples(index=False):
        g = eligible[eligible["equipment_key"] == p.equipment_key]
        g = g[["equipment_key", "hour_start_utc", p.load_tag_name, p.tag_name]].dropna()
        if g.empty:
            continue
        expected = p.intercept + p.slope * g[p.load_tag_name]
        residual = g[p.tag_name] - expected
        z = residual / p.sigma_eff
        z_bad = BAD_DIRECTION[p.tag_name] * z
        out = pd.DataFrame({
            "equipment_key": p.equipment_key, "tag_name": p.tag_name,
            "hour_start_utc": g["hour_start_utc"].to_numpy(),
            "actual_value": g[p.tag_name].to_numpy(), "expected_value": expected.to_numpy(),
            "residual": residual.to_numpy(), "z_score": z.to_numpy(), "z_bad": z_bad.to_numpy(),
        })
        # 滚动中位数: 单个小时的偶发波动不会触发告警,持续偏离才会。
        # 只在"连续运行的小时段"内滚动: 停机/检修之后窗口重新开始,不让停机前的旧数据影响重启后的评分
        segment = (out["hour_start_utc"].diff() != pd.Timedelta(hours=1)).cumsum()
        out["z_bad_smooth"] = out.groupby(segment)["z_bad"].transform(
            lambda s: s.rolling(cfg.smoothing_hours, min_periods=cfg.min_smoothing_points).median())
        pieces.append(out)
    return pd.concat(pieces, ignore_index=True) if pieces else pd.DataFrame()


def risk_level(score: pd.Series, cfg: TwinConfig) -> pd.Series:
    """把异常评分映射成风险等级。"""
    level = pd.Series("HEALTHY", index=score.index, dtype=object)
    level[score >= cfg.watch_z] = "WATCH"
    level[score >= cfg.warning_z] = "WARNING"
    level[score >= cfg.critical_z] = "CRITICAL"
    return level


def health_index(score: pd.Series, cfg: TwinConfig) -> pd.Series:
    """异常评分 -> 健康指数: 评分 <= 1 为 100 分,达到 critical_z 为 0 分,中间线性。"""
    frac = ((score - 1.0) / (cfg.critical_z - 1.0)).clip(lower=0.0, upper=1.0)
    return (100.0 * (1.0 - frac)).round(1)


def build_equipment_health(wide: pd.DataFrame, residuals: pd.DataFrame, cfg: TwinConfig) -> pd.DataFrame:
    """
    汇总成"设备 × 小时"的健康表:
      anomaly_score = 各 tag 平滑后 z 分数的最大值(下限为 0);top_tag_name = 贡献最大的 tag
    没有评分的小时(停机、暖机、数据不足)保留一行,评分为空,方便报表里区分"没数据"和"健康"。
    """
    valid = residuals.dropna(subset=["z_bad_smooth"])
    idx = valid.groupby(["equipment_key", "hour_start_utc"])["z_bad_smooth"].idxmax()
    top = valid.loc[idx, ["equipment_key", "hour_start_utc", "tag_name", "z_bad_smooth"]].rename(
        columns={"tag_name": "top_tag_name", "z_bad_smooth": "anomaly_score"})
    top["anomaly_score"] = top["anomaly_score"].clip(lower=0.0).round(3)

    base_cols = ["equipment_key", "site_key", "date_key", "hour_start_utc", "hour_start_local",
                 "availability_pct", "is_eligible"]
    health = wide[base_cols].merge(top, on=["equipment_key", "hour_start_utc"], how="left")
    health["health_index"] = health_index(health["anomaly_score"], cfg).where(health["anomaly_score"].notna())
    health["risk_level"] = risk_level(health["anomaly_score"], cfg).where(health["anomaly_score"].notna())
    availability = health["availability_pct"]
    health["status"] = np.select(
        [availability.isna(), availability >= cfg.min_availability_pct, availability <= 1.0],
        ["UNKNOWN", "RUNNING", "STOPPED"], default="PARTIAL")
    return health


def build_alert_episodes(health: pd.DataFrame, cfg: TwinConfig) -> pd.DataFrame:
    """
    把"评分 >= alert_z"的小时合并成告警事件。两次告警间隔超过 alert_gap_hours 就算新事件。
    """
    hot = health[health["anomaly_score"] >= cfg.alert_z].sort_values(["equipment_key", "hour_start_utc"])
    if hot.empty:
        return pd.DataFrame(columns=["alert_id", "equipment_key", "site_key", "start_utc", "end_utc",
                                     "peak_score", "peak_risk_level", "top_tag_name", "alert_hours"])
    gap = hot.groupby("equipment_key")["hour_start_utc"].diff() > pd.Timedelta(hours=cfg.alert_gap_hours)
    hot = hot.assign(_episode=gap.groupby(hot["equipment_key"]).cumsum().fillna(0).astype(int))
    rows = []
    for (equipment_key, _), g in hot.groupby(["equipment_key", "_episode"]):
        peak = g.loc[g["anomaly_score"].idxmax()]
        rows.append({"equipment_key": int(equipment_key), "site_key": int(g["site_key"].iloc[0]),
                     "start_utc": g["hour_start_utc"].min(), "end_utc": g["hour_start_utc"].max(),
                     "peak_score": float(peak["anomaly_score"]),
                     "peak_risk_level": str(peak["risk_level"]), "top_tag_name": str(peak["top_tag_name"]),
                     "alert_hours": int(len(g))})
    alerts = pd.DataFrame(rows).sort_values(["start_utc", "equipment_key"]).reset_index(drop=True)
    alerts.insert(0, "alert_id", np.arange(1, len(alerts) + 1))
    return alerts


def build_current_state(health: pd.DataFrame) -> pd.DataFrame:
    """每台设备取"最近一个有评分的小时"作为当前孪生状态,同时记录最新数据时间和运行状态。"""
    latest_any = health.sort_values("hour_start_utc").groupby("equipment_key").tail(1)
    scored = health.dropna(subset=["anomaly_score"]).sort_values("hour_start_utc").groupby("equipment_key").tail(1)
    state = latest_any[["equipment_key", "site_key", "hour_start_utc", "status"]].rename(
        columns={"hour_start_utc": "as_of_utc"})
    state = state.merge(scored[["equipment_key", "hour_start_utc", "anomaly_score", "health_index",
                                "risk_level", "top_tag_name"]].rename(columns={"hour_start_utc": "last_scored_utc"}),
                        on="equipment_key", how="left")
    return state.reset_index(drop=True)


# -----------------------------------------------------------------------------
# 4. 推演(what-if): 直接使用拟合好的模型参数
# -----------------------------------------------------------------------------
def predict_expected(params: pd.DataFrame, equipment_uid: str, load_value: float) -> pd.DataFrame:
    """给定负载 tag 的取值,预测该设备其他所有 tag 的期望值和 ±3σ 正常区间。"""
    p = params[params["equipment_uid"] == equipment_uid].copy()
    p["expected"] = p["intercept"] + p["slope"] * load_value
    p["lower_3sigma"] = p["expected"] - 3 * p["sigma_eff"]
    p["upper_3sigma"] = p["expected"] + 3 * p["sigma_eff"]
    p["in_baseline_load_range"] = (load_value >= p["load_min"]) & (load_value <= p["load_max"])
    return p[["equipment_uid", "tag_name", "expected", "lower_3sigma", "upper_3sigma", "in_baseline_load_range"]]


def max_load_for_limit(params: pd.DataFrame, equipment_uid: str, tag_name: str, limit: float) -> float | None:
    """反解: 为了让某 tag 的期望值不超过 limit,负载最大能到多少。斜率不为正则返回 None。"""
    p = params[(params["equipment_uid"] == equipment_uid) & (params["tag_name"] == tag_name)]
    if p.empty or p["slope"].iloc[0] <= 1e-9:
        return None
    return float((limit - p["intercept"].iloc[0]) / p["slope"].iloc[0])
