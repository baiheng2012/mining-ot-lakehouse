-- 创建只读登录,Power BI 使用它,而不是 sa(最小权限原则)
-- 密码由命令行变量 PBI_PASSWORD 传入,不写进文件,避免被提交到 Git
USE master;
GO
IF NOT EXISTS (SELECT 1 FROM sys.server_principals WHERE name = 'pbi_reader')
    CREATE LOGIN pbi_reader WITH PASSWORD = '$(PBI_PASSWORD)';
GO
USE ot_dwh;
GO
IF NOT EXISTS (SELECT 1 FROM sys.database_principals WHERE name = 'pbi_reader')
    CREATE USER pbi_reader FOR LOGIN pbi_reader;
GO
-- 只授予 gold 架构的查询权限
GRANT SELECT ON SCHEMA::gold TO pbi_reader;
GO
