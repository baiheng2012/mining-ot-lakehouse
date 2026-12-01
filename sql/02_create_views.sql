-- =============================================================================
-- 02_create_views.sql
-- 面向分析的宽视图,把维度属性并进事实表,方便直接查询或在 BI 里直接导入。
-- =============================================================================
USE ot_dwh;
GO

CREATE OR ALTER VIEW gold.vw_equipment_shift AS
SELECT d.calendar_date AS shift_date,
       sh.shift_name,
       s.site_code, s.site_name,
       e.area_name, e.equipment_uid, e.equipment_type, e.equipment_name,
       f.availability_pct, f.data_coverage_pct, f.avg_running_load,
       f.avg_vibration, f.max_vibration, f.avg_bearing_temp, f.max_bearing_temp,
       f.dq_good_pct
FROM gold.fact_equipment_shift f
JOIN gold.dim_equipment e  ON e.equipment_key = f.equipment_key
JOIN gold.dim_site s       ON s.site_key      = f.site_key
JOIN gold.dim_date d       ON d.date_key      = f.shift_date_key
JOIN gold.dim_shift sh     ON sh.shift_key    = f.shift_key;
GO

CREATE OR ALTER VIEW gold.vw_dq_daily AS
SELECT d.calendar_date AS utc_date,
       s.site_code, e.equipment_uid, t.tag_uid, t.tag_name,
       q.row_count, q.expected_rows, q.completeness_pct, q.usable_pct,
       q.bad_quality_rows, q.out_of_range_rows, q.spike_rows, q.stuck_rows,
       q.questionable_rows, q.late_arrival_rows
FROM gold.fact_dq_daily q
JOIN gold.dim_tag t       ON t.tag_key       = q.tag_key
JOIN gold.dim_equipment e ON e.equipment_key = q.equipment_key
JOIN gold.dim_site s      ON s.site_key      = q.site_key
JOIN gold.dim_date d      ON d.date_key      = q.date_key;
GO
