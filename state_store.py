"""
db/state_store.py
─────────────────
Reads and writes MetaData.dbo.MetadataOpenMirroring on the Fabric SQL endpoint.

Connection model
────────────────
The state store is a Fabric SQL database, not on-prem SQL Server.
Fabric SQL endpoints use Entra ID (AAD) authentication — Windows Integrated
Security does not apply here.  We authenticate with the same Service Principal
used for OneLake, via the ActiveDirectoryServicePrincipal ODBC authentication
mode, so no additional credential is needed.

Connection string format:
    Driver={ODBC Driver 18 for SQL Server};
    Server=<guid>.datawarehouse.fabric.microsoft.com;
    Database=MetaData;
    Authentication=ActiveDirectoryServicePrincipal;
    UID=<client-id>;
    PWD=<client-secret>;

Responsibilities
────────────────
- Load all active table definitions at the start of each run
- Persist WatermarkValue + FileSeq after every successful batch upload
- Record run status (SUCCESS / SKIPPED / ERROR / RESEEDING) for observability
- Reset state when a reseed is requested (schema drift handling)

This module is the only layer that writes to the Fabric SQL state store.
"""

from datetime import datetime
import pyodbc
import config


def _state_conn_str() -> str:
    """
    Builds the connection string for the Fabric SQL endpoint.
    Uses ActiveDirectoryServicePrincipal auth with the SP from config.
    """
    return (
        f"DRIVER={config.SQL_DRIVER};"
        f"SERVER={config.FABRIC_SQL_ENDPOINT};"
        f"DATABASE={config.STATE_DATABASE};"
        "Authentication=ActiveDirectoryServicePrincipal;"
        f"UID={config.FABRIC_CLIENT_ID};"
        f"PWD={config.FABRIC_CLIENT_SECRET};"
        "Encrypt=yes;TrustServerCertificate=no;"
    )


def open_state_conn() -> pyodbc.Connection:
    """Opens a connection to the Fabric SQL state-store database."""
    return pyodbc.connect(_state_conn_str())


def load_active_tables(conn: pyodbc.Connection) -> list[dict]:
    """
    Returns one dict per active row in MetadataOpenMirroring, ordered by TableKey.
    Every routing attribute is returned verbatim — nothing is inferred.
    Column names are mapped to lowercase keys so the rest of the codebase
    remains consistent regardless of the SQL naming convention.
    """
    cur = conn.cursor()
    cur.execute(f"""
        SELECT
            TableKey,
            SourceDatabase,
            SourceSchema,
            SourceTable,
            PrimaryKey,
            WatermarkCol,
            InitialLoadChunkDays,
            WatermarkValue,
            FileSeq,
            NeedsReseed
        FROM  [{config.STATE_SCHEMA}].[{config.STATE_TABLE}]
        WHERE IsActive = 1
        ORDER BY TableKey
    """)
    # Map to snake_case keys so pipeline.py and the rest of the codebase
    # don't need to know about the CamelCase SQL naming convention.
    col_map = {
        "TableKey":             "table_key",
        "SourceDatabase":       "source_database",
        "SourceSchema":         "source_schema",
        "SourceTable":          "source_table",
        "PrimaryKey":           "primary_key",
        "WatermarkCol":         "watermark_col",
        "InitialLoadChunkDays": "initial_load_chunk_days",
        "WatermarkValue":       "watermark_value",
        "FileSeq":              "file_seq",
        "NeedsReseed":          "needs_reseed",
    }
    sql_cols = [d[0] for d in cur.description]
    rows = []
    for row in cur.fetchall():
        rows.append({col_map[sql_col]: val
                     for sql_col, val in zip(sql_cols, row)})
    return rows


def save_batch_success(
    conn: pyodbc.Connection,
    table_key: str,
    watermark: datetime,
    file_seq: int,
    rows_processed: int,
    files_uploaded: int,
) -> None:
    """
    Called after every successful Parquet upload.
    Advances WatermarkValue and FileSeq so a mid-run crash is safe to resume.
    Also clears NeedsReseed in case this is the first batch of a reseed run.
    """
    conn.execute(f"""
        UPDATE [{config.STATE_SCHEMA}].[{config.STATE_TABLE}]
        SET    WatermarkValue = ?,
               FileSeq        = ?,
               NeedsReseed    = 0,
               LastRunAt      = SYSDATETIME(),
               LastRunStatus  = 'SUCCESS',
               LastError      = NULL,
               RowsLastRun    = ?,
               FilesLastRun   = ?
        WHERE  TableKey = ?
    """, watermark, file_seq, rows_processed, files_uploaded, table_key)
    conn.commit()


def save_skipped(conn: pyodbc.Connection, table_key: str) -> None:
    """Recorded when a table has no new rows to process."""
    conn.execute(f"""
        UPDATE [{config.STATE_SCHEMA}].[{config.STATE_TABLE}]
        SET    LastRunAt     = SYSDATETIME(),
               LastRunStatus = 'SKIPPED',
               RowsLastRun   = 0,
               FilesLastRun  = 0
        WHERE  TableKey = ?
    """, table_key)
    conn.commit()


def save_error(conn: pyodbc.Connection, table_key: str, error_msg: str) -> None:
    """Recorded when an unhandled exception occurs for a table."""
    conn.execute(f"""
        UPDATE [{config.STATE_SCHEMA}].[{config.STATE_TABLE}]
        SET    LastRunAt     = SYSDATETIME(),
               LastRunStatus = 'ERROR',
               LastError     = ?
        WHERE  TableKey = ?
    """, error_msg[:4000], table_key)
    conn.commit()


def reset_for_reseed(conn: pyodbc.Connection, table_key: str) -> None:
    """
    Clears WatermarkValue and FileSeq so the next extract is a full load.
    Sets NeedsReseed = 0 and LastRunStatus = 'RESEEDING' as an audit marker.
    Called before the Landing Zone folder is purged on OneLake.
    """
    conn.execute(f"""
        UPDATE [{config.STATE_SCHEMA}].[{config.STATE_TABLE}]
        SET    WatermarkValue = NULL,
               FileSeq        = 0,
               NeedsReseed    = 0,
               LastRunStatus  = 'RESEEDING'
        WHERE  TableKey = ?
    """, table_key)
    conn.commit()
