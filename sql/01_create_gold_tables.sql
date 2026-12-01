-- =============================================================================
-- 01_create_gold_tables.sql
-- 在 ot_dwh 库里创建 gold 架构下的星型模型。脚本可重复执行(先删后建)。
-- 注意: 重新执行会清空表,之后需要重新运行 load_sqlserver 载入数据。
-- 不建外键: 数据仓库为了批量加载速度,通常只强制主键,关系在 BI 层建模。
-- =============================================================================
IF DB_ID('ot_dwh') IS NULL CREATE DATABASE ot_dwh;
GO
USE ot_dwh;
GO
IF SCHEMA_ID('gold') IS NULL EXEC('CREATE SCHEMA gold');
GO

DROP VIEW  IF EXISTS gold.vw_equipment_shift;
DROP VIEW  IF EXISTS gold.vw_dq_daily;
DROP TABLE IF EXISTS gold.fact_dq_daily;
DROP TABLE IF EXISTS gold.fact_equipment_shift;
DROP TABLE IF EXISTS gold.fact_equipment_hourly;
DROP TABLE IF EXISTS gold.fact_tag_hourly;
DROP TABLE IF EXISTS gold.dim_shift;
DROP TABLE IF EXISTS gold.dim_date;
DROP TABLE IF EXISTS gold.dim_tag;
DROP TABLE IF EXISTS gold.dim_equipment;
DROP TABLE IF EXISTS gold.dim_site;
GO

-- ---------------------------- 维度表 ----------------------------
CREATE TABLE gold.dim_site (
    site_key   INT           NOT NULL PRIMARY KEY,
    site_code  VARCHAR(10)   NOT NULL,
    site_name  NVARCHAR(100) NOT NULL,
    timezone   VARCHAR(50)   NOT NULL
);

CREATE TABLE gold.dim_equipment (
    equipment_key  INT           NOT NULL PRIMARY KEY,
    equipment_uid  VARCHAR(30)   NOT NULL,
    site_key       INT           NOT NULL,
    site_code      VARCHAR(10)   NOT NULL,
    site_name      NVARCHAR(100) NOT NULL,
    area_code      VARCHAR(10)   NOT NULL,
    area_name      NVARCHAR(100) NOT NULL,
    equipment_id   VARCHAR(20)   NOT NULL,
    equipment_type VARCHAR(20)   NOT NULL,
    equipment_name NVARCHAR(100) NOT NULL,
    hierarchy_path VARCHAR(100)  NOT NULL
);

CREATE TABLE gold.dim_tag (
    tag_key       INT          NOT NULL PRIMARY KEY,
    tag_uid       VARCHAR(60)  NOT NULL,
    equipment_key INT          NOT NULL,
    equipment_uid VARCHAR(30)  NOT NULL,
    tag_name      VARCHAR(40)  NOT NULL,
    quantity      VARCHAR(30)  NOT NULL,
    unit          VARCHAR(20)  NOT NULL,
    is_load_tag   BIT          NOT NULL,
    valid_min     FLOAT        NOT NULL,
    valid_max     FLOAT        NOT NULL,
    raw_tag_name  VARCHAR(100) NOT NULL,
    raw_unit      VARCHAR(20)  NOT NULL
);

CREATE TABLE gold.dim_date (
    date_key      INT         NOT NULL PRIMARY KEY,   -- yyyymmdd
    calendar_date DATE        NOT NULL,
    [year]        INT         NOT NULL,
    [quarter]     INT         NOT NULL,
    [month]       INT         NOT NULL,
    month_name    VARCHAR(20) NOT NULL,
    day_of_month  INT         NOT NULL,
    day_of_week   INT         NOT NULL,               -- 1 = Sunday
    day_name      VARCHAR(20) NOT NULL,
    week_of_year  INT         NOT NULL,
    is_weekend    BIT         NOT NULL
);

CREATE TABLE gold.dim_shift (
    shift_key   INT         NOT NULL PRIMARY KEY,
    shift_name  VARCHAR(10) NOT NULL,
    shift_hours VARCHAR(20) NOT NULL
);

-- ---------------------------- 事实表 ----------------------------
CREATE TABLE gold.fact_tag_hourly (
    tag_key          INT       NOT NULL,
    equipment_key    INT       NOT NULL,
    site_key         INT       NOT NULL,
    date_key         INT       NOT NULL,              -- 本地日期
    hour_start_utc   DATETIME2(0) NOT NULL,
    hour_start_local DATETIME2(0) NOT NULL,
    sample_count     INT       NOT NULL,
    valid_count      INT       NOT NULL,
    good_count       INT       NOT NULL,
    suspect_count    INT       NOT NULL,
    bad_count        INT       NOT NULL,
    avg_value        FLOAT     NULL,
    min_value        FLOAT     NULL,
    max_value        FLOAT     NULL,
    stddev_value     FLOAT     NULL,
    completeness_pct FLOAT     NULL,
    usable_pct       FLOAT     NULL,
    CONSTRAINT pk_fact_tag_hourly PRIMARY KEY (tag_key, hour_start_utc)
);

CREATE TABLE gold.fact_equipment_hourly (
    equipment_key      INT          NOT NULL,
    site_key           INT          NOT NULL,
    date_key           INT          NOT NULL,         -- 本地日期
    shift_date_key     INT          NOT NULL,         -- 班次所属日期(夜班跨午夜)
    shift_key          INT          NOT NULL,
    hour_start_utc     DATETIME2(0) NOT NULL,
    hour_start_local   DATETIME2(0) NOT NULL,
    load_valid_samples INT          NULL,
    running_samples    INT          NULL,
    availability_pct   FLOAT        NULL,
    data_coverage_pct  FLOAT        NULL,
    avg_running_load   FLOAT        NULL,
    avg_vibration      FLOAT        NULL,
    max_vibration      FLOAT        NULL,
    avg_bearing_temp   FLOAT        NULL,
    max_bearing_temp   FLOAT        NULL,
    dq_good_pct        FLOAT        NULL,
    CONSTRAINT pk_fact_equipment_hourly PRIMARY KEY (equipment_key, hour_start_utc)
);

CREATE TABLE gold.fact_equipment_shift (
    equipment_key      INT   NOT NULL,
    site_key           INT   NOT NULL,
    shift_date_key     INT   NOT NULL,
    shift_key          INT   NOT NULL,
    load_valid_samples INT   NULL,
    running_samples    INT   NULL,
    availability_pct   FLOAT NULL,
    data_coverage_pct  FLOAT NULL,
    avg_running_load   FLOAT NULL,
    avg_vibration      FLOAT NULL,
    max_vibration      FLOAT NULL,
    avg_bearing_temp   FLOAT NULL,
    max_bearing_temp   FLOAT NULL,
    dq_good_pct        FLOAT NULL,
    CONSTRAINT pk_fact_equipment_shift PRIMARY KEY (equipment_key, shift_date_key, shift_key)
);

CREATE TABLE gold.fact_dq_daily (
    tag_key           INT   NOT NULL,
    equipment_key     INT   NOT NULL,
    site_key          INT   NOT NULL,
    date_key          INT   NOT NULL,                 -- UTC 日期
    row_count         INT   NOT NULL,
    expected_rows     INT   NOT NULL,
    bad_quality_rows  INT   NOT NULL,
    out_of_range_rows INT   NOT NULL,
    spike_rows        INT   NOT NULL,
    stuck_rows        INT   NOT NULL,
    questionable_rows INT   NOT NULL,
    late_arrival_rows INT   NOT NULL,
    good_rows         INT   NOT NULL,
    completeness_pct  FLOAT NULL,
    usable_pct        FLOAT NULL,
    CONSTRAINT pk_fact_dq_daily PRIMARY KEY (tag_key, date_key)
);
GO
