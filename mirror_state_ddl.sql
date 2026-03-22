-- ──────────────────────────────────────────────────────────────────────────────
-- sql/mirror_state_ddl.sql
--
-- Run against the Fabric SQL database: MetaData
-- Connect via its SQL Analytics Endpoint in the Fabric portal.
--
-- The Service Principal used by the Python script must be granted at least
-- db_datareader + db_datawriter on this database so it can read and update rows.
-- ──────────────────────────────────────────────────────────────────────────────

-- ── Table ─────────────────────────────────────────────────────────────────────

CREATE TABLE dbo.MetadataOpenMirroring (

    -- ── Identity ──────────────────────────────────────────────────────────────
    -- Unique label for the table; also used as the Landing Zone folder name on
    -- OneLake. Convention: SourceDatabase.SourceSchema.SourceTable
    TableKey                NVARCHAR(200)   NOT NULL
                                CONSTRAINT PK_MetadataOpenMirroring PRIMARY KEY,

    -- ── Source location (all three explicit — nothing is derived by the script) ─
    SourceDatabase          NVARCHAR(128)   NOT NULL,   -- "abc"
    SourceSchema            NVARCHAR(128)   NOT NULL,   -- "dbo"
    SourceTable             NVARCHAR(128)   NOT NULL,   -- "SalesFact"

    -- ── Replication config ────────────────────────────────────────────────────
    PrimaryKey              NVARCHAR(500)   NOT NULL,   -- "SalesKey"  or  "Col1,Col2"
    WatermarkCol            NVARCHAR(128)   NOT NULL,   -- "_LastUpdatetime"

    -- ── Initial load chunking ─────────────────────────────────────────────────
    -- Controls how the initial (and reseed) full load is broken into smaller
    -- bounded date-range queries.
    --
    -- WHY THIS MATTERS:
    --   OFFSET/FETCH paging still forces SQL Server to scan and sort from the
    --   beginning of the result set for every page — on a 100 GB table that is
    --   more expensive than one big query, not less.
    --
    --   Date-range chunking replaces that with independent WHERE clauses:
    --     WHERE WatermarkCol >= @chunkStart AND WatermarkCol < @chunkEnd
    --   Each chunk is a small, bounded scan that SQL Server can execute in batch
    --   mode on the CCI and release memory from before moving to the next chunk.
    --
    -- Set smaller (e.g. 7) for very large or heavily loaded tables.
    -- Set larger  (e.g. 90) for smaller or lightly loaded tables.
    -- NULL falls back to a single full-table scan (only appropriate for tiny tables).
    InitialLoadChunkDays    INT             NULL DEFAULT 30,

    -- ── State (managed by the Python script — do not edit except NeedsReseed) ──
    WatermarkValue          DATETIME2(7)    NULL,       -- NULL = full load pending
    FileSeq                 BIGINT          NOT NULL DEFAULT 0,

    -- ── Control flags (operator-facing) ──────────────────────────────────────
    IsActive                BIT             NOT NULL DEFAULT 1,
        -- 0 = skip this table on the next run without removing the row

    NeedsReseed             BIT             NOT NULL DEFAULT 0,
        -- Set to 1 to trigger a schema-drift reseed.
        -- The script will: delete the Landing Zone folder on OneLake,
        -- reset WatermarkValue = NULL and FileSeq = 0, then perform
        -- a clean full load. The flag is cleared automatically.

    -- ── Observability (written by the script after every run) ─────────────────
    LastRunAt               DATETIME2(7)    NULL,
    LastRunStatus           NVARCHAR(20)    NULL,   -- SUCCESS | SKIPPED | ERROR | RESEEDING
    LastError               NVARCHAR(MAX)   NULL,
    RowsLastRun             BIGINT          NULL,
    FilesLastRun            INT             NULL

);
GO

-- ──────────────────────────────────────────────────────────────────────────────
-- Seed: one row per table to mirror.
-- To onboard additional tables simply INSERT more rows — no code changes needed.
-- ──────────────────────────────────────────────────────────────────────────────

INSERT INTO dbo.MetadataOpenMirroring
    (TableKey, SourceDatabase, SourceSchema, SourceTable,
     PrimaryKey, WatermarkCol, InitialLoadChunkDays, IsActive)
VALUES
    ('abc.dbo.SalesFact', 'abc', 'dbo', 'SalesFact',
     'SalesKey', '_LastUpdatetime', 30, 1);

-- Additional table examples:
-- ('abc.dbo.DimProduct', 'abc', 'dbo', 'DimProduct', 'ProductKey', '_LastUpdatetime', 90, 1),
-- ('xyz.dbo.OrderFact',  'xyz', 'dbo', 'OrderFact',  'OrderKey',   'ModifiedDate',    7,  1);
GO

-- ──────────────────────────────────────────────────────────────────────────────
-- Schema-drift reseed: set NeedsReseed = 1 for the affected table.
-- The next run handles everything automatically — no manual OneLake changes needed.
--
-- UPDATE dbo.MetadataOpenMirroring
-- SET    NeedsReseed = 1
-- WHERE  TableKey = 'abc.dbo.SalesFact';
-- ──────────────────────────────────────────────────────────────────────────────
