"""
db/state_store.py
─────────────────
Reads and writes abc_ext.dbo.MetadataOpenMirroring on the on-prem SQL Server.

Connection model
────────────────
Uses Windows Integrated Security — the same as source connections.
The state store database (abc_ext) is on the same SQL Server instance as the
source databases, so no extra firewall rules or credentials are required.

Each worker thread calls open_state_conn() independently; there is no shared
connection across threads.
"""

from datetime import datetime
import pyodbc
import config


def open_state_conn() -> pyodbc.Connection:
    """Opens a Windows-auth connection to the abc_ext state-store database."""
    return pyodbc.connect(config.sql_conn_str(config.STATE_DATABASE))


def load_active_tables(conn: pyodbc.Connection) -> list[dict]:
    """
    Returns one dict per active row in MetadataOpenMirroring.
    CamelCase SQL columns are mapped to snake_case keys.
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
            LoadType,
            FullLoadChunks,
            SchemaFingerprint,
            WatermarkValue,
            FileSeq,
            NeedsReseed,
            LastRunDurationSeconds
        FROM  [{config.STATE_SCHEMA}].[{config.STATE_TABLE}]
        WHERE IsActive = 1
        ORDER BY TableKey
    """)
    col_map = {
        "TableKey":               "table_key",
        "SourceDatabase":         "source_database",
        "SourceSchema":           "source_schema",
        "SourceTable":            "source_table",
        "PrimaryKey":             "primary_key",
        "WatermarkCol":           "watermark_col",         # may be None
        "LoadType":               "load_type",
        "FullLoadChunks":         "full_load_chunks",
        "SchemaFingerprint":      "schema_fingerprint",    # may be None
        "WatermarkValue":         "watermark_value",
        "FileSeq":                "file_seq",
        "NeedsReseed":            "needs_reseed",
        "LastRunDurationSeconds": "last_run_duration_seconds",
    }
    sql_cols = [d[0] for d in cur.description]
    return [
        {col_map[c]: v for c, v in zip(sql_cols, row)}
        for row in cur.fetchall()
    ]


def save_batch_success(
    conn: pyodbc.Connection,
    table_key: str,
    watermark: datetime | None,
    file_seq: int,
    rows_processed: int,
    files_uploaded: int,
    duration_seconds: int,
) -> None:
    """
    Called after every successful Parquet write.
    Advances WatermarkValue and FileSeq incrementally so a mid-run crash
    is safe to resume from the last committed batch.
    Watermark may be None for full-load-only tables (no watermark column).
    """
    conn.execute(f"""
        UPDATE [{config.STATE_SCHEMA}].[{config.STATE_TABLE}]
        SET    WatermarkValue         = ?,
               FileSeq                = ?,
               NeedsReseed            = 0,
               LastRunAt              = SYSDATETIME(),
               LastRunStatus          = 'SUCCESS',
               LastError              = NULL,
               RowsLastRun            = ?,
               FilesLastRun           = ?,
               LastRunDurationSeconds = ?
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
    """
    Clears WatermarkValue and FileSeq so the next extract is a clean full load.
    Does NOT clear SchemaFingerprint — that is updated separately by
    save_schema_fingerprint() so the new schema is recorded after the reseed.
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


def save_schema_fingerprint(
    conn: pyodbc.Connection, table_key: str, fingerprint: str
) -> None:
    """
    Persists the current schema fingerprint after a successful run or reseed.
    Called whenever the fingerprint has changed (drift detected) or on first run.
    """
    conn.execute(f"""
        UPDATE [{config.STATE_SCHEMA}].[{config.STATE_TABLE}]
        SET    SchemaFingerprint = ?
        WHERE  TableKey = ?
    """, fingerprint, table_key)
    conn.commit()
