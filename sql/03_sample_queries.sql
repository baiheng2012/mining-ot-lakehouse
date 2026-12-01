USE ot_dwh;
GO

-- 0. 孤儿键检查: 事实表里的键在维度表中找不到的行数,全部应为 0
SELECT 'fact_tag_hourly -> dim_tag' AS check_name, COUNT(*) AS orphan_rows
FROM gold.fact_tag_hourly f LEFT JOIN gold.dim_tag d ON d.tag_key = f.tag_key WHERE d.tag_key IS NULL
UNION ALL
SELECT 'fact_equipment_hourly -> dim_equipment', COUNT(*)
FROM gold.fact_equipment_hourly f LEFT JOIN gold.dim_equipment d ON d.equipment_key = f.equipment_key WHERE d.equipment_key IS NULL
UNION ALL
SELECT 'fact_equipment_hourly -> dim_date (local date)', COUNT(*)
FROM gold.fact_equipment_hourly f LEFT JOIN gold.dim_date d ON d.date_key = f.date_key WHERE d.date_key IS NULL
UNION ALL
SELECT 'fact_equipment_shift -> dim_date (shift date)', COUNT(*)
FROM gold.fact_equipment_shift f LEFT JOIN gold.dim_date d ON d.date_key = f.shift_date_key WHERE d.date_key IS NULL
UNION ALL
SELECT 'fact_dq_daily -> dim_tag', COUNT(*)
FROM gold.fact_dq_daily f LEFT JOIN gold.dim_tag d ON d.tag_key = f.tag_key WHERE d.tag_key IS NULL;

-- 1. 各站点、各班次的平均可用率(只看数据覆盖率 >= 80% 的完整班次)
SELECT site_code, shift_name,
       COUNT(*) AS shifts,
       ROUND(AVG(availability_pct), 2) AS avg_availability_pct
FROM gold.vw_equipment_shift
WHERE data_coverage_pct >= 80
GROUP BY site_code, shift_name
ORDER BY site_code, shift_name;

-- 2. 每台设备振动最高的 3 个小时(窗口函数 ROW_NUMBER)
WITH ranked AS (
    SELECT e.equipment_uid, f.hour_start_utc, f.max_vibration,
           ROW_NUMBER() OVER (PARTITION BY e.equipment_uid ORDER BY f.max_vibration DESC) AS rn
    FROM gold.fact_equipment_hourly f
    JOIN gold.dim_equipment e ON e.equipment_key = f.equipment_key
    WHERE f.max_vibration IS NOT NULL
)
SELECT equipment_uid, hour_start_utc, max_vibration
FROM ranked WHERE rn <= 3
ORDER BY equipment_uid, rn;

-- 3. 数据质量最差的 10 个 tag
SELECT TOP 10 tag_uid,
       ROUND(AVG(usable_pct), 2) AS avg_usable_pct,
       SUM(stuck_rows) AS stuck_rows,
       SUM(spike_rows) AS spike_rows
FROM gold.vw_dq_daily
GROUP BY tag_uid
ORDER BY avg_usable_pct ASC;
