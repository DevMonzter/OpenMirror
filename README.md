# fabric-mirror

Metadata-driven, watermark-based replication from on-premises SQL Server 2019
to Microsoft Fabric via **Open Mirroring**.

Native Fabric SQL Server Mirroring requires SQL Server 2022 as a minimum, so
for SQL Server 2019 Open Mirroring is the only available path regardless of
table type. This project owns the extraction and serialisation layer, writing
batched Parquet files directly to the Open Mirroring Landing Zone on OneLake.
Fabric handles compaction, Delta table management, and downstream availability
automatically.

---

## Architecture

```
┌──────────────────────────────────────────┐       ┌──────────────────────────┐
│  On-premises network                     │       │  Microsoft Fabric        │
│                                          │       │                          │
│  SQL Server 2019  ──LAN──►              │       │  OneLake Landing Zone    │
│  (source + abc_ext state store)  Python  │─:443─►│  (Open Mirroring)        │
│                           script         │       │                          │
│                      (on gateway machine)│       │  Delta Tables            │
└──────────────────────────────────────────┘       └──────────────────────────┘
```

The script runs on the **Power BI On-premises Data Gateway machine**, which
already has LAN access to SQL Server and outbound HTTPS (port 443) to Azure.
The gateway *service* is not in the data path — the machine is used purely as
an execution host.

Parquet files are written **directly to OneLake** using DuckDB's Azure
extension (`abfss://` URI scheme). No local staging files are created.

---

## Project Structure

```
fabric-mirror/
├── main.py                  Entry point — logging, thread pool, run orchestration
├── config.py                Infrastructure config + Key Vault secret loader
├── pipeline.py              Per-table control flow (schema check → extract → write)
├── db/
│   ├── source.py            SQL Server connections, schema fetch, extraction strategies
│   └── state_store.py       Reads/writes abc_ext.dbo.MetadataOpenMirroring
├── onelake/
│   ├── landing_zone.py      _metadata.json management + folder purge (ADLS SDK)
│   └── parquet_writer.py    DuckDB direct-to-OneLake Parquet writer
├── sql/
│   └── mirror_state_ddl.sql DDL for the state-store table in abc_ext
├── requirements.txt
└── .gitignore
```

---

## Prerequisites

**On the gateway machine:**

```
pip install -r requirements.txt
```

ODBC Driver 18 for SQL Server must be installed:
https://learn.microsoft.com/en-us/sql/connect/odbc/download-odbc-driver-for-sql-server

**First-time DuckDB Azure extension install** (run once manually before
scheduling — requires outbound internet access):

```python
import duckdb
duckdb.connect().execute("INSTALL azure")
```

---

## Setup

### 1. Create the state-store table

Run `sql/mirror_state_ddl.sql` against `abc_ext` on your on-prem SQL Server.
This creates `dbo.MetadataOpenMirroring` and seeds an initial row for
`abc.dbo.SalesFact`.

### 2. Configure environment variables

Set these on the gateway machine *(System Properties → Advanced →
Environment Variables)*:

| Variable | Description |
|---|---|
| `SQL_SERVER` | SQL Server instance, e.g. `MYSERVER\SQLINSTANCE` |
| `SQL_PORT` | Override if port 1433 is blocked (see note below) |
| `KEY_VAULT_URL` | Key Vault URL, e.g. `https://your-vault.vault.azure.net/` |
| `USE_MANAGED_IDENTITY` | `true` to use the machine's managed identity for Key Vault auth |
| `MAX_CONCURRENT_TABLES` | Parallel table limit (default `40`) |
| `FULL_LOAD_GAP_WARN_SECONDS` | Warning threshold for full-reload gap (default `30`) |

#### Port 1433 workaround

If port 1433 is blocked between the gateway machine and SQL Server, either:

- Set `SQL_PORT` to the port SQL Server is listening on (e.g. `1434`)
- Use Named Pipes: set `SQL_SERVER = np:\\MYSERVER\pipe\sql\query` and
  leave `SQL_PORT` unset

### 3. Provision Key Vault secrets

The following secrets must exist in your Key Vault. The Windows service
account (or managed identity) running the Scheduled Task needs the
**Key Vault Secrets User** role on the vault.

| Secret name | Description |
|---|---|
| `fabric-tenant-id` | Azure AD tenant ID |
| `fabric-client-id` | Service Principal client ID |
| `fabric-client-secret` | Service Principal client secret |
| `fabric-workspace-id` | Fabric workspace GUID |
| `fabric-mirrored-db-id` | Open Mirrored database GUID |

The Service Principal needs **Fabric Workspace Member** role.

### 4. SQL Server permissions

The Windows service account running the Scheduled Task needs:
- `db_datareader` on every source database listed in `MetadataOpenMirroring`
- `db_datawriter` on `abc_ext` (to update the state table)

### 5. Schedule the task

Run once in an elevated PowerShell to register a daily 02:00 task:

```powershell
$action  = New-ScheduledTaskAction `
             -Execute  "C:\Python311\python.exe" `
             -Argument "C:\mirror\main.py"
$trigger = New-ScheduledTaskTrigger -Daily -At "02:00AM"
Register-ScheduledTask -TaskName "FabricMirrorDaily" `
  -Action $action -Trigger $trigger -RunLevel Highest
```

---

## Metadata Table: `abc_ext.dbo.MetadataOpenMirroring`

All table-level configuration lives here. No code changes are required to
onboard new tables or change replication behaviour.

| Column | Type | Description |
|---|---|---|
| `TableKey` | `NVARCHAR(200)` PK | Unique label; also the Landing Zone folder name. Convention: `db.schema.table` |
| `SourceDatabase` | `NVARCHAR(128)` | Source database name, e.g. `abc` |
| `SourceSchema` | `NVARCHAR(128)` | Source schema, e.g. `dbo` |
| `SourceTable` | `NVARCHAR(128)` | Source table name, e.g. `SalesFact` |
| `PrimaryKey` | `NVARCHAR(500)` | PK column(s), comma-separated. First column is the range-split key for full loads. Must be numeric (`bigint`, `int`, etc.) for even PK-range chunking |
| `WatermarkCol` | `NVARCHAR(128)` NULL | Datetime column used to identify changed rows. Required when `LoadType = 'Incremental'`; may be `NULL` for `LoadType = 'Full'` |
| `LoadType` | `NVARCHAR(20)` | `'Incremental'` (default) or `'Full'` (see below) |
| `FullLoadChunks` | `INT` NULL | Number of PK-range chunks for full loads. Default `20`. `NULL` = single full-table scan (tiny tables only) |
| `SchemaFingerprint` | `NVARCHAR(64)` NULL | SHA-256 of the table's column definitions. Populated on first run; drift auto-triggers a reseed |
| `WatermarkValue` | `DATETIME2(7)` NULL | Last successfully replicated watermark. `NULL` = full load pending |
| `FileSeq` | `BIGINT` | Last Parquet file sequence number uploaded |
| `IsActive` | `BIT` | `0` = skip this table without removing the row |
| `NeedsReseed` | `BIT` | Set to `1` to manually trigger a full reload |
| `LastRunAt` | `DATETIME2(7)` | Timestamp of last run |
| `LastRunStatus` | `NVARCHAR(20)` | `SUCCESS` \| `SKIPPED` \| `ERROR` \| `RESEEDING` |
| `LastError` | `NVARCHAR(MAX)` | Error message from last failed run |
| `RowsLastRun` | `BIGINT` | Rows processed in the last run |
| `FilesLastRun` | `INT` | Parquet files uploaded in the last run |
| `LastRunDurationSeconds` | `INT` | Wall-clock seconds for the last run |

---

## Load Types

### `LoadType = 'Incremental'` (default)

Reads only rows where `WatermarkCol > last WatermarkValue`. Uses
`OFFSET/FETCH` paging. Appropriate for large fact tables — only changed rows
are transferred each run.

`WatermarkCol` is required. Tables with `bigint` primary keys are fully
supported; the watermark column can be any `datetime2`/`datetime` column.

### `LoadType = 'Full'`

Purges the Landing Zone folder and performs a complete reload on every run.
`WatermarkCol` may be `NULL` — no watermark column is required.

⚠️ **Gap warning**: the Delta table in Fabric is unavailable from the moment
the Landing Zone folder is deleted until Open Mirroring finishes processing
the uploaded files (~30–60 seconds after the last file lands). The gap equals
the total upload duration. The script logs a `WARNING` before purging if the
previous run exceeded `FULL_LOAD_GAP_WARN_SECONDS`. Only use `'Full'` for
small reference/lookup tables where the reload completes quickly.

---

## Full-Load Extraction: PK-Range Chunking

For full loads (initial load, reseed, or `LoadType = 'Full'`), the script
splits the table into `FullLoadChunks` equal PK-range bands and issues one
bounded `SELECT` per band:

```sql
SELECT * FROM [dbo].[SalesFact] WITH (NOLOCK)
WHERE  [SalesKey] >= @lo AND [SalesKey] < @hi
ORDER  BY [SalesKey]
```

**Why this works well with CCI:** SQL Server performs *segment elimination* on
range predicates — it skips entire column segments whose min/max don't
intersect the range, so only the relevant compressed data is decompressed and
read. CPU and memory stay flat across the entire load regardless of table size.
`bigint` PKs are ideal: the arithmetic is exact, and division into equal bands
is perfectly even.

**Tuning guide:**

| Table size | Suggested `FullLoadChunks` | Target rows/chunk |
|---|---|---|
| < 5M rows | 5–10 | ~500K–1M |
| 5M–50M rows | 20 (default) | ~250K–2.5M |
| 50M–500M rows | 50–100 | ~500K–10M |
| > 500M rows | 100–200 | ~2.5M–5M |

Each chunk produces one Parquet file. Open Mirroring compacts files
automatically — there is no need to combine them on the client side.

---

## Schema Management

### Explicit schema from `sys.columns`

At the start of every table run, the script queries `sys.columns JOIN sys.types`
to build a deterministic `pyarrow.Schema`. Every batch is cast to this schema,
so all Parquet files for a table are structurally identical regardless of the
data in each batch.

SQL Server → PyArrow type mappings:

| SQL Server type | PyArrow type |
|---|---|
| `bigint` | `int64` |
| `int` | `int32` |
| `smallint` | `int16` |
| `tinyint` | `int8` |
| `bit` | `bool_` |
| `decimal`, `numeric` | `decimal128(precision, scale)` |
| `float` | `float64` |
| `real` | `float32` |
| `money` | `decimal128(19, 4)` |
| `smallmoney` | `decimal128(10, 4)` |
| `char`, `varchar`, `text`, `nchar`, `nvarchar`, `ntext` | `string` |
| `date` | `date32` |
| `time` | `time64('us')` |
| `datetime`, `smalldatetime`, `datetime2` | `timestamp('us')` |
| `datetimeoffset` | `timestamp('us', tz='UTC')` |
| `uniqueidentifier` | `string` |
| `binary`, `varbinary`, `image`, `timestamp`, `rowversion` | `binary` |
| `xml`, `json` | `string` |
| anything else | `string` (logged as warning) |

### Automatic schema drift detection

A SHA-256 fingerprint of the column definitions is computed from `sys.columns`
on every run and compared with `SchemaFingerprint` in the metadata table.

- **First run**: fingerprint is `NULL` → baseline is recorded, no reseed.
- **Subsequent runs**: if the fingerprint matches → proceed normally.
- **Schema drift detected**: fingerprint differs → `WARNING` is logged, new
  fingerprint is stored, and a reseed is triggered automatically.

The reseed purges the Landing Zone folder, resets `WatermarkValue = NULL`
and `FileSeq = 0`, and performs a clean full load with the new schema.

### Manual reseed

For a data reset or other non-schema reason:

```sql
UPDATE dbo.MetadataOpenMirroring
SET    NeedsReseed = 1
WHERE  TableKey = 'abc.dbo.SalesFact';
```

---

## Onboarding New Tables

No code changes required. Insert a row into `dbo.MetadataOpenMirroring`:

```sql
-- Incremental table (fact table with bigint PK and watermark)
INSERT INTO dbo.MetadataOpenMirroring
    (TableKey, SourceDatabase, SourceSchema, SourceTable,
     PrimaryKey, WatermarkCol, LoadType, FullLoadChunks, IsActive)
VALUES
    ('abc.dbo.OrderFact', 'abc', 'dbo', 'OrderFact',
     'OrderKey', '_LastUpdatetime', 'Incremental', 20, 1);

-- Full-reload table (small lookup, no watermark needed)
INSERT INTO dbo.MetadataOpenMirroring
    (TableKey, SourceDatabase, SourceSchema, SourceTable,
     PrimaryKey, WatermarkCol, LoadType, FullLoadChunks, IsActive)
VALUES
    ('abc.dbo.DimCurrency', 'abc', 'dbo', 'DimCurrency',
     'CurrencyKey', NULL, 'Full', NULL, 1);
```

The next scheduled run picks up the new row automatically and performs the
initial full load.

---

## Concurrency

Tables are mirrored in parallel using a `ThreadPoolExecutor` capped at
`MAX_CONCURRENT_TABLES` (default 40). With 150 tables and 40 workers,
the pool fills immediately and processes tables in waves — at steady state
roughly 40 tables are in flight at any moment.

Each worker thread opens its own SQL Server and state-store connections.
DuckDB connections are thread-local (one per worker). There is no shared
mutable state between threads.

---

## Open Mirroring Landing Zone Contract

The script follows the Open Mirroring file protocol automatically:

| Requirement | Implementation |
|---|---|
| `_metadata.json` with `keyColumns` | Written once per table; never overwritten |
| 20-digit zero-padded filenames | `{file_seq:020d}.parquet`; sequence persisted in `FileSeq` |
| Monotonically increasing sequence | Guaranteed by state store; reseed resets to 1 |
| `__rowMarker__ = 4` (UPSERT) | Added to every incremental batch |
| No marker on initial load | Omitted; Open Mirroring treats absence as INSERT |
| Parquet compaction | Handled automatically by Open Mirroring (Delta V-Order) |

---

## Logging

Rotating log file at `C:\mirror\logs\mirror_fabric.log` (10 MB × 5 files).
Also echoed to stdout/stderr for Scheduled Task capture.

Log entries include per-table strategy, chunk progress, row counts, file sizes,
watermark advancement, schema fingerprint changes, and gap warnings.