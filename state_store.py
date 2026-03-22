"""
db/state_store.py
─────────────────
Reads and writes MetaData.dbo.MetadataOpenMirroring on the Fabric SQL endpoint.

Connection model
────────────────
Fabric SQL uses Entra ID (AAD) authentication via the Service Principal.
Each call to open_state_conn() returns a fresh connection — callers
(pipeline.py worker threads) each hold their own connection so there is
no shared-state concurrency issue.
"""

from datetime import datetime
import pyodbc
import config


def _state_conn_str() -> str:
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
    CamelCase column names are mapped to snake_case keys so the rest of the
    codebase is insulated from the SQL naming convention.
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
            NullWatermarkSentinel,
            InitialLoadChunkDays,
            IsFullDailyLoad,
            WatermarkValue,
            FileSeq,
            NeedsReseed,
            LastRunDurationSeconds
        FROM  [{config.STATE_SCHEMA}].[{config.STATE_TABLE}]
        WHERE IsActive = 1
        ORDER BY TableKey
    """)
    col_map = {
        "TableKey":                "table_key",
        "SourceDatabase":          "source_database",
        "SourceSchema":            "source_schema",
        "SourceTable":             "source_table",
        "PrimaryKey":              "primary_key",
        "WatermarkCol":            "watermark_col",
        "NullWatermarkSentinel":   "null_watermark_sentinel",
        "InitialLoadChunkDays":    "initial_load_chunk_days",
        "IsFullDailyLoad":         "is_full_daily_load",
        "WatermarkValue":          "watermark_value",
        "FileSeq":                 "file_seq",
        "NeedsReseed":             "needs_reseed",
        "LastRunDurationSeconds":  "last_run_duration_seconds",
    }
    sql_cols = [d[0] for d in cur.description]
    return [
        {col_map[c]: v for c, v in zip(sql_cols, row)}
        for row in cur.fetchall()
    ]


def save_batch_success(
    conn: pyodbc.Connection,
    table_key: str,
    watermark: datetime,
    file_seq: int,
    rows_processed: int,
    files_uploaded: int,
    duration_seconds: int,
) -> None:
    """Called after every successful Parquet upload. Advances state incrementally."""
    conn.execute(f"""
        UPDATE [{config.STATE_SCHEMA}].[{config.STATE_TABLE}]
        SET    WatermarkValue          = ?,
               FileSeq                 = ?,
               NeedsReseed             = 0,
               LastRunAt               = SYSDATETIME(),
               LastRunStatus           = 'SUCCESS',
               LastError               = NULL,
               RowsLastRun             = ?,
               FilesLastRun            = ?,
               LastRunDurationSeconds  = ?
        WHERE  TableKey = ?
    """, watermark, file_seq, rows_processed, files_uploaded,
         duration_seconds, table_key)
    conn.commit()


def save_skipped(conn: pyodbc.Connection, table_key: str) -> None:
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
    conn.execute(f"""
        UPDATE [{config.STATE_SCHEMA}].[{config.STATE_TABLE}]
        SET    LastRunAt     = SYSDATETIME(),
               LastRunStatus = 'ERROR',
               LastError     = ?
        WHERE  TableKey = ?
    """, error_msg[:4000], table_key)
    conn.commit()


def reset_for_reseed(conn: pyodbc.Connection, table_key: str) -> None:
    """Clears watermark and file_seq for a clean full reload."""
    conn.execute(f"""
        UPDATE [{config.STATE_SCHEMA}].[{config.STATE_TABLE}]
        SET    WatermarkValue = NULL,
               FileSeq        = 0,
               NeedsReseed    = 0,
               LastRunStatus  = 'RESEEDING'
        WHERE  TableKey = ?
    """, table_key)
    conn.commit()
