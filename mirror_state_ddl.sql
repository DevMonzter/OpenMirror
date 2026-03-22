-- ──────────────────────────────────────────────────────────────────────────────
-- sql/mirror_state_ddl.sql
--
-- Run against the Fabric SQL database: MetaData
-- Connect via its SQL Analytics Endpoint in the Fabric portal.
-- ──────────────────────────────────────────────────────────────────────────────

CREATE TABLE dbo.MetadataOpenMirroring (

    -- ── Identity ──────────────────────────────────────────────────────────────
    TableKey                NVARCHAR(200)   NOT NULL
                                CONSTRAINT PK_MetadataOpenMirroring PRIMARY KEY,

    -- ── Source location ───────────────────────────────────────────────────────
    SourceDatabase          NVARCHAR(128)   NOT NULL,   -- "abc"
    SourceSchema            NVARCHAR(128)   NOT NULL,   -- "dbo"
    SourceTable             NVARCHAR(128)   NOT NULL,   -- "SalesFact"

    -- ── Replication config ────────────────────────────────────────────────────
    PrimaryKey              NVARCHAR(500)   NOT NULL,   -- "SalesKey" or "Col1,Col2"
    WatermarkCol            NVARCHAR(128)   NOT NULL,   -- "_LastUpdatetime"

    -- ── NULL watermark handling ───────────────────────────────────────────────
    -- Rows where WatermarkCol IS NULL are treated as if their value is this
    -- sentinel date, so they are included in the first chunk of every full load
    -- and never silently dropped.  '1900-01-01' is the default; override per
    -- table if your data uses a different epoch.
    NullWatermarkSentinel   DATETIME2(7)    NOT NULL DEFAULT '1900-01-01',

    -- ── Initial / reseed load chunking ────────────────────────────────────────
    -- Controls date-range chunk size for full loads (initial + reseed).
    -- Set smaller (e.g. 7)  for very large or heavily loaded tables.
    -- Set larger  (e.g. 90) for small tables.
    -- NULL = single full-table scan (only for tiny tables).
    InitialLoadChunkDays    INT             NULL DEFAULT 30,

    -- ── Full daily reload ─────────────────────────────────────────────────────
    -- When 1, the script purges the Landing Zone folder and performs a full
    -- reload on every run, regardless of WatermarkValue.
    --
    -- ⚠ IMPORTANT — THE GAP:
    --   The Delta table in Fabric will be unavailable from the moment the
    --   Landing Zone folder is deleted until the last Parquet chunk has been
    --   uploaded and processed by Open Mirroring (~30-60 seconds after upload).
    --   Gap duration ≈ time to complete the full upload.
    --
    --   Suitable for:  small lookup / reference tables that load in seconds.
    --   Not suitable:  large fact tables — use watermark-based incremental
    --                  replication instead (LoadType = 'Incremental').
    LoadType                NVARCHAR(20)    NOT NULL DEFAULT 'Incremental'
        CONSTRAINT CK_MetadataOpenMirroring_LoadType
            CHECK (LoadType IN ('Full', 'Incremental')),

    -- ── State (managed by the script — do not edit except NeedsReseed) ────────
    WatermarkValue          DATETIME2(7)    NULL,       -- NULL = full load pending
    FileSeq                 BIGINT          NOT NULL DEFAULT 0,

    -- ── Control flags (operator-facing) ──────────────────────────────────────
    IsActive                BIT             NOT NULL DEFAULT 1,
    NeedsReseed             BIT             NOT NULL DEFAULT 0,

    -- ── Observability ─────────────────────────────────────────────────────────
    LastRunAt               DATETIME2(7)    NULL,
    LastRunStatus           NVARCHAR(20)    NULL,   -- SUCCESS | SKIPPED | ERROR | RESEEDING
    LastError               NVARCHAR(MAX)   NULL,
    RowsLastRun             BIGINT          NULL,
    FilesLastRun            INT             NULL,
    LastRunDurationSeconds  INT             NULL    -- used to warn on slow full reloads

);
GO

-- ── Seed ──────────────────────────────────────────────────────────────────────

INSERT INTO dbo.MetadataOpenMirroring
    (TableKey, SourceDatabase, SourceSchema, SourceTable,
     PrimaryKey, WatermarkCol, NullWatermarkSentinel,
     InitialLoadChunkDays, LoadType, IsActive)
VALUES
    ('abc.dbo.SalesFact', 'abc', 'dbo', 'SalesFact',
     'SalesKey', '_LastUpdatetime', '1900-01-01',
     30, 'Incremental', 1);

-- Small lookup table example (full daily reload acceptable):
-- ('abc.dbo.DimCurrency', 'abc', 'dbo', 'DimCurrency',
--  'CurrencyKey', '_LastUpdatetime', '1900-01-01',
--  NULL, 'Full', 1);
GO

-- ── Schema-drift reseed ───────────────────────────────────────────────────────
--
-- UPDATE dbo.MetadataOpenMirroring
-- SET    NeedsReseed = 1
-- WHERE  TableKey = 'abc.dbo.SalesFact';
-- ──────────────────────────────────────────────────────────────────────────────
