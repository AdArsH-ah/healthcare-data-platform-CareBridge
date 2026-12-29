-- CareBridge Azure SQL Serving Layer DDL (Deployment Blueprint)
-- Local simulation executes the equivalent schema and queries in DuckDB (`data/gold/carebridge.duckdb`).

CREATE SCHEMA ctl;
GO
CREATE SCHEMA gold;
GO

CREATE TABLE ctl.watermarks (
    source_name       VARCHAR(100) NOT NULL PRIMARY KEY,
    watermark_column  VARCHAR(100) NOT NULL,
    watermark_value   DATETIME2    NULL,
    last_batch_id     VARCHAR(100) NULL,
    rows_committed    INT          NOT NULL DEFAULT 0,
    updated_at_utc    DATETIME2    NOT NULL DEFAULT SYSUTCDATETIME()
);
GO

CREATE OR ALTER PROCEDURE ctl.usp_advance_watermark
    @source_name      VARCHAR(100),
    @pipeline_run_id  VARCHAR(100),
    @new_watermark    DATETIME2,
    @rows_committed   INT
AS
BEGIN
    SET NOCOUNT ON;
    MERGE ctl.watermarks AS tgt
    USING (SELECT @source_name AS source_name) AS src
    ON tgt.source_name = src.source_name
    WHEN MATCHED AND (@new_watermark > COALESCE(tgt.watermark_value, '1900-01-01')) THEN
        UPDATE SET watermark_value = @new_watermark,
                   last_batch_id   = @pipeline_run_id,
                   rows_committed  = @rows_committed,
                   updated_at_utc  = SYSUTCDATETIME()
    WHEN NOT MATCHED THEN
        INSERT (source_name, watermark_column, watermark_value, last_batch_id, rows_committed)
        VALUES (@source_name, 'updated_at', @new_watermark, @pipeline_run_id, @rows_committed);
END;
GO
