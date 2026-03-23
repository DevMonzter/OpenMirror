-- ──────────────────────────────────────────────────────────────────────────────
-- sql/mirror_state_ddl.sql
--
-- Run against abc_ext on the same on-prem SQL Server instance as the source.
-- Uses Windows Integrated Security — no separate credentials required.
-- ──────────────────────────────────────────────────────────────────────────────

USE abc_ext;
GO

CREATE TABLE dbo.MetadataOpenMirroring (

    -- ── Identity ──────────────────────────────────────────────────────────────
    -- Unique label; also used as the Landing Zone folder name on OneLake.
    -- Convention: SourceDatabase.SourceSchema.SourceTable
    TableKey            NVARCHAR(200)   NOT NULL
                            CONSTRAINT PK_MetadataOpenMirroring PRIMARY KEY,

    -- ── Source location ───────────────────────────────────────────────────────
    SourceDatabase      NVARCHAR(128)   NOT NULL,   -- "abc"
    SourceSchema        NVARCHAR(128)   NOT NULL,   -- "dbo"
    SourceTable         NVARCHAR(128)   NOT NULL,   -- "SalesFact"

    -- ── Replication config ────────────────────────────────────────────────────
    PrimaryKey          NVARCHAR(500)   NOT NULL,
        -- Comma-separated PK column(s): "SalesKey" or "Col1,Col2".
        -- The first column is used as the range-split key for full loads.
        -- Must be a numeric type (bigint, int, smallint, etc.) for even chunking;
        -- non-numeric PKs fall back to a single full-table scan with a warning.

    WatermarkCol        NVARCHAR(128)   NULL,
        -- The datetime2/datetime column used to identify changed rows.
        -- Required when LoadType = 'Incremental'.
        -- May be NULL when LoadType = 'Full' (no incremental capability needed).
    CONSTRAINT CK_MetadataOpenMirroring_WatermarkRequired
        CHECK (LoadType = 'Full' OR WatermarkCol IS NOT NULL),

    -- ── Load strategy ─────────────────────────────────────────────────────────
    LoadType            NVARCHAR(20)    NOT NULL DEFAULT 'Incremental',
    CONSTRAINT CK_MetadataOpenMirroring_LoadType
        CHECK (LoadType IN ('Full', 'Incremental')),

    -- ── Full-load chunking ────────────────────────────────────────────────────
    -- Controls how many PK-range chunks the full load (and reseed) is split into.
    -- Each chunk issues one bounded WHERE PK >= @lo AND PK < @hi query and
    -- produces one Parquet file.  Open Mirroring compacts files automatically.
    --
    -- Tuning guide:
    --   Aim for chunks of ~500K–1M rows each.
    --   E.g. 100M-row table → FullLoadChunks = 100 (1M rows/chunk)
    --         10M-row table → FullLoadChunks = 20  (500K rows/chunk)
    -- NULL = single full-table scan (only for tiny tables).
    FullLoadChunks      INT             NULL DEFAULT 20,

    -- ── Schema fingerprint (automatic drift detection) ────────────────────────
    -- SHA-256 hash (first 64 chars) of the table's column definitions, computed
    -- from sys.columns at the start of every run.
    -- If the current fingerprint differs from the stored value the script
    -- automatically triggers a reseed and updates this column.
    -- NULL = fingerprint not yet computed (first run).
    SchemaFingerprint   NVARCHAR(64)    NULL,

    -- ── State (managed by the script — do not edit except NeedsReseed) ────────
    WatermarkValue      DATETIME2(7)    NULL,       -- NULL = full load pending
    FileSeq             BIGINT          NOT NULL DEFAULT 0,

    -- ── Control flags (operator-facing) ──────────────────────────────────────
    IsActive            BIT             NOT NULL DEFAULT 1,
        -- 0 = skip this table without removing the row

    NeedsReseed         BIT             NOT NULL DEFAULT 0,
        -- Set to 1 to force a full reload (schema drift, data reset, etc.)
        -- The script handles everything automatically; no manual OneLake changes needed.

    -- ── Observability ─────────────────────────────────────────────────────────
    LastRunAt               DATETIME2(7)    NULL,
    LastRunStatus           NVARCHAR(20)    NULL,   -- SUCCESS | SKIPPED | ERROR | RESEEDING
    LastError               NVARCHAR(MAX)   NULL,
    RowsLastRun             BIGINT          NULL,
    FilesLastRun            INT             NULL,
    LastRunDurationSeconds  INT             NULL
);
GO

-- ── Seed ──────────────────────────────────────────────────────────────────────

INSERT INTO dbo.MetadataOpenMirroring
    (TableKey, SourceDatabase, SourceSchema, SourceTable,
     PrimaryKey, WatermarkCol, LoadType, FullLoadChunks, IsActive)
VALUES
    ('abc.dbo.SalesFact', 'abc', 'dbo', 'SalesFact',
     'SalesKey', '_LastUpdatetime', 'Incremental', 20, 1);

-- Full-load-only table (no watermark column needed):
-- ('abc.dbo.DimCurrency', 'abc', 'dbo', 'DimCurrency',
--  'CurrencyKey', NULL, 'Full', 10, 1);
GO

-- ── Manual reseed ─────────────────────────────────────────────────────────────
-- Schema drift is detected automatically via SchemaFingerprint.
-- For a manual reseed (data reset, etc.):
--
-- UPDATE dbo.MetadataOpenMirroring
-- SET    NeedsReseed = 1
-- WHERE  TableKey = 'abc.dbo.SalesFact';
-- ──────────────────────────────────────────────────────────────────────────────
