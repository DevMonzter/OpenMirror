# fabric-mirror

Metadata-driven, watermark-based replication from on-premises SQL Server 2022
(including tables with Clustered Columnstore Indexes) to Microsoft Fabric via
**Open Mirroring**.

Native Fabric SQL Server Mirroring does not support CCI tables. This project
owns the extraction and serialisation layer, writing batched Parquet files
directly to the Open Mirroring Landing Zone on OneLake. Fabric handles
compaction, Delta table management, and downstream availability.

---

## Architecture

```
┌─────────────────────────────────┐         ┌────────────────────────────┐
│  On-premises network            │         │  Microsoft Fabric (cloud)  │
│                                 │         │                            │
│  SQL Server 2022 ──LAN──►       │         │  OneLake Landing Zone      │
│  (source tables + abc_ext)      │─HTTPS──►│  (Open Mirroring)          │
│                         Python  │  :443   │                            │
│                         script  │         │  Delta Tables              │
│                    (on gateway  │         └────────────────────────────┘
│                     machine)    │
└─────────────────────────────────┘
```

The script runs on the **Power BI On-premises Data Gateway machine** — or any
server with equivalent network position. The gateway *service* is not in the
data path. The machine is used purely as an execution host because it already
has LAN access to SQL Server and outbound HTTPS (port 443) to Azure.

---

## Project Structure

```
fabric-mirror/
├── main.py                  Entry point — orchestrates the run
├── config.py                Infrastructure config (server, Fabric credentials, tuning)
├── db/
│   ├── state_store.py       Reads and writes abc_ext.dbo.mirror_state
│   └── source.py            Connects to source databases, extracts batches
├── onelake/
│   ├── client.py            Builds the authenticated OneLake ADLS client
│   ├── landing_zone.py      Manages Landing Zone folders and _metadata.json
│   └── parquet_writer.py    Serialises PyArrow tables to Parquet files
├── sql/
│   └── mirror_state_ddl.sql DDL for the state-store table in abc_ext
├── logs/                    Rotating log files (gitignored)
├── requirements.txt
└── .gitignore
```

---

## Prerequisites

**On the gateway machine:**

```
pip install pyodbc pyarrow azure-storage-file-datalake azure-identity
```

ODBC Driver 18 for SQL Server must be installed:
https://learn.microsoft.com/en-us/sql/connect/odbc/download-odbc-driver-for-sql-server

---

## Setup

### 1. Create the state-store table

Run `sql/mirror_state_ddl.sql` against your `abc_ext` database. This creates
`dbo.mirror_state` and seeds the initial row for `abc.dbo.SalesFact`.

### 2. Configure credentials

Set these environment variables on the gateway machine
*(System Properties → Advanced → Environment Variables)*:

| Variable | Description |
|---|---|
| `SQL_SERVER` | SQL Server instance, e.g. `MYSERVER\SQLINSTANCE` |
| `FABRIC_TENANT_ID` | Azure AD tenant ID |
| `FABRIC_CLIENT_ID` | Service Principal client ID |
| `FABRIC_CLIENT_SECRET` | Service Principal client secret |
| `FABRIC_WORKSPACE_ID` | Fabric workspace GUID |
| `FABRIC_MIRRORED_DB_ID` | Mirrored database GUID |

SQL Server uses **Windows Integrated Security** — no username/password needed.
The Windows service account running the task needs:
- `db_datareader` on every source database listed in `mirror_state`
- `db_datawriter` on `abc_ext`

The **Service Principal** needs Fabric Workspace **Member** role.
OneLake uses Fabric RBAC — no separate ADLS RBAC assignment is required.

### 3. Schedule the task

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

## Adding a New Table

No code changes are needed. Insert a row into `abc_ext.dbo.mirror_state`:

```sql
INSERT INTO dbo.mirror_state
    (table_key, source_database, source_schema, source_table,
     primary_key, watermark_col, is_active)
VALUES
    ('abc.dbo.DimProduct', 'abc', 'dbo', 'DimProduct',
     'ProductKey', '_LastUpdatetime', 1);
```

The next scheduled run picks it up automatically and performs the initial
full load.

---

## Handling Schema Drift

If a source table's schema changes (columns added, types altered), set
`needs_reseed = 1` for that table:

```sql
UPDATE dbo.mirror_state
SET    needs_reseed = 1
WHERE  table_key = 'abc.dbo.SalesFact';
```

On the next run the script will:
1. Delete the table's Landing Zone folder on OneLake
2. Reset `watermark_value = NULL` and `file_seq = 0`
3. Recreate `_metadata.json` with the current primary key
4. Perform a clean full load

---

## Replication Modes

| Scenario | `__rowMarker__` | Notes |
|---|---|---|
| Initial full load | *(absent)* | Open Mirroring treats all rows as INSERT |
| Incremental run | `4` (UPSERT) | Fabric resolves INSERT vs UPDATE using `primary_key` |

Incremental rows are identified by `WHERE watermark_col > last_watermark_value`.
The watermark is advanced per batch only after a successful upload, so a
mid-run crash is safe to re-run.
