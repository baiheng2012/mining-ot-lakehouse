-- =============================================================================
-- 04_twin_tables.sql
-- 数字孪生相关的 Gold 表和视图。可重复执行(先删后建)。
-- 注意: 如果重新执行了 01_create_gold_tables.sql,不会影响本文件的表,
--       但本文件重新执行后需要重新运行 load_sqlserver 载入数据。
-- =============================================================================
USE ot_dwh;
GO

DROP VIEW  IF EXISTS gold.vw_twin_state;
DROP VIEW  IF EXISTS gold.vw_twin_alerts;
DROP VIEW  IF EXISTS gold.vw_equipment_health_hourly;
DROP TABLE IF EXISTS gold.twin_state_current;
DROP TABLE IF EXISTS gold.fact_twin_alert;
DROP TABLE IF EXISTS gold.fact_equipment_health_hourly;
DROP TABLE IF EXISTS gold.fact_twin_residual_hourly;
DROP TABLE IF EXISTS gold.twin_model_params;
GO

-- 模型参数表: 一行一个"设备-tag"期望值模型,相当于最小化的模型登记表(Model Registry)
CREATE TABLE gold.twin_model_params (
    equipment_key      INT          NOT NULL,
    equipment_uid      VARCHAR(30)  NOT NULL,
    tag_name           VARCHAR(40)  NOT NULL,
    load_tag_name      VARCHAR(40)  NOT NULL,
    intercept          FLOAT        NOT NULL,
    slope              FLOAT        NOT NULL,
    sigma_resid        FLOAT        NOT NULL,
    sigma_eff          FLOAT        NOT NULL,
    r2                 FLOAT        NULL,
    n_baseline         INT          NOT NULL,
    load_min           FLOAT        NOT NULL,
    load_max           FLOAT        NOT NULL,
    baseline_start_utc DATETIME2(0) NOT NULL,
    baseline_end_utc   DATETIME2(0) NOT NULL,
    trained_at_utc     DATETIME2(0) NOT NULL,
    CONSTRAINT pk_twin_model_params PRIMARY KEY (equipment_key, tag_name)
);

-- 残差表: 实际值、期望值、残差、z 分数(Power BI 用来画"实际 vs 期望"曲线)
CREATE TABLE gold.fact_twin_residual_hourly (
    tag_key        INT          NOT NULL,
    equipment_key  INT          NOT NULL,
    hour_start_utc DATETIME2(0) NOT NULL,
    actual_value   FLOAT        NOT NULL,
    expected_value FLOAT        NOT NULL,
    residual       FLOAT        NOT NULL,
    z_score        FLOAT        NOT NULL,
    z_bad_smooth   FLOAT        NULL,      -- 按恶化方向取符号并平滑后的 z 分数,前几个小时为空
    CONSTRAINT pk_fact_twin_residual_hourly PRIMARY KEY (tag_key, hour_start_utc)
);

-- 设备健康表: 没有评分的小时(停机、暖机)保留一行,评分为 NULL
CREATE TABLE gold.fact_equipment_health_hourly (
    equipment_key    INT          NOT NULL,
    site_key         INT          NOT NULL,
    date_key         INT          NOT NULL,       -- 本地日期
    hour_start_utc   DATETIME2(0) NOT NULL,
    hour_start_local DATETIME2(0) NOT NULL,
    availability_pct FLOAT        NULL,
    is_eligible      BIT          NOT NULL,
    top_tag_name     VARCHAR(40)  NULL,
    anomaly_score    FLOAT        NULL,
    health_index     FLOAT        NULL,
    risk_level       VARCHAR(10)  NULL,
    status           VARCHAR(10)  NOT NULL,
    CONSTRAINT pk_fact_equipment_health_hourly PRIMARY KEY (equipment_key, hour_start_utc)
);

CREATE TABLE gold.fact_twin_alert (
    alert_id        INT          NOT NULL PRIMARY KEY,
    equipment_key   INT          NOT NULL,
    site_key        INT          NOT NULL,
    start_utc       DATETIME2(0) NOT NULL,
    end_utc         DATETIME2(0) NOT NULL,
    peak_score      FLOAT        NOT NULL,
    peak_risk_level VARCHAR(10)  NOT NULL,
    top_tag_name    VARCHAR(40)  NULL,
    alert_hours     INT          NOT NULL
);

CREATE TABLE gold.twin_state_current (
    equipment_key  INT          NOT NULL PRIMARY KEY,
    site_key       INT          NOT NULL,
    as_of_utc      DATETIME2(0) NOT NULL,
    status         VARCHAR(10)  NOT NULL,
    last_scored_utc DATETIME2(0) NULL,
    anomaly_score  FLOAT        NULL,
    health_index   FLOAT        NULL,
    risk_level     VARCHAR(10)  NULL,
    top_tag_name   VARCHAR(40)  NULL
);
GO

-- 视图: 并入设备和站点属性,供 Power BI 直接使用
CREATE OR ALTER VIEW gold.vw_equipment_health_hourly AS
SELECT s.site_code, e.equipment_uid, e.equipment_type, e.equipment_name,
       h.hour_start_utc, h.hour_start_local, h.status, h.is_eligible,
       h.anomaly_score, h.health_index, h.risk_level, h.top_tag_name
FROM gold.fact_equipment_health_hourly h
JOIN gold.dim_equipment e ON e.equipment_key = h.equipment_key
JOIN gold.dim_site s      ON s.site_key      = h.site_key;
GO

CREATE OR ALTER VIEW gold.vw_twin_alerts AS
SELECT a.alert_id, s.site_code, e.equipment_uid, e.equipment_type, e.equipment_name,
       a.start_utc, a.end_utc, a.alert_hours, a.peak_score, a.peak_risk_level, a.top_tag_name
FROM gold.fact_twin_alert a
JOIN gold.dim_equipment e ON e.equipment_key = a.equipment_key
JOIN gold.dim_site s      ON s.site_key      = a.site_key;
GO

CREATE OR ALTER VIEW gold.vw_twin_state AS
SELECT s.site_code, e.equipment_uid, e.equipment_type, e.equipment_name, e.area_name,
       t.as_of_utc, t.status, t.last_scored_utc, t.anomaly_score, t.health_index, t.risk_level, t.top_tag_name
FROM gold.twin_state_current t
JOIN gold.dim_equipment e ON e.equipment_key = t.equipment_key
JOIN gold.dim_site s      ON s.site_key      = t.site_key;
GO
