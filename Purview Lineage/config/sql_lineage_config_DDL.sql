-- Schema for the SQL-side lineage config table.
-- Maintain this manually (or via a deployment pipeline) so the SQL
-- collector knows how staging tables roll up into final tables.
--
-- One row per "this proc reads source X, writes target Y". A proc with
-- 3 sources and 1 target gets 3 rows; the collector groups them by
-- proc_name into one Purview lineage edge.

IF SCHEMA_ID('ops') IS NULL EXEC ('CREATE SCHEMA ops AUTHORIZATION dbo;');
GO

IF OBJECT_ID('ops.lineage_map', 'U') IS NOT NULL DROP TABLE ops.lineage_map;
GO

CREATE TABLE ops.lineage_map (
    source_schema    SYSNAME       NOT NULL,
    source_table     SYSNAME       NOT NULL,
    target_schema    SYSNAME       NOT NULL,
    target_table     SYSNAME       NOT NULL,
    proc_name        SYSNAME       NOT NULL,
    description      NVARCHAR(400) NULL,
    updated_at       DATETIME2(0)  NOT NULL CONSTRAINT df_lineage_map_updated_at DEFAULT SYSUTCDATETIME(),
    CONSTRAINT pk_lineage_map PRIMARY KEY
        (proc_name, source_schema, source_table, target_schema, target_table)
);
GO

CREATE INDEX ix_lineage_map_target ON ops.lineage_map (target_schema, target_table);
CREATE INDEX ix_lineage_map_source ON ops.lineage_map (source_schema, source_table);
GO

-- Example rows -- adjust to your shape:
INSERT INTO ops.lineage_map (source_schema, source_table, target_schema, target_table, proc_name, description) VALUES
    ('staging', 'sales',     'dbo', 'fact_sales',    'dbo.usp_load_fact_sales',    'Stage -> final fact load'),
    ('staging', 'customers', 'dbo', 'dim_customer',  'dbo.usp_load_dim_customer',  'Stage -> final dim load');
GO
