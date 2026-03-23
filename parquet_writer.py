"""
onelake/parquet_writer.py
─────────────────────────
Writes Parquet files directly to the OneLake Landing Zone using DuckDB's
Azure extension — no local staging file required.

Why DuckDB instead of pyarrow
──────────────────────────────
pyarrow writes Parquet to a local path and then a second step uploads the file
via the ADLS SDK.  DuckDB's Azure extension writes Parquet directly to ADLS
Gen2 over HTTPS in a single operation, using its own highly optimised columnar
serialiser (the same engine Raki Rahman used to hit 1.2 billion rows/minute in
his Open Mirroring benchmark).

OneLake exposes the standard ADLS Gen2 DFS API, so DuckDB's `abfss://` URI
scheme works against it without modification.

DuckDB session
──────────────
Each call to write() uses an in-process DuckDB connection that is initialised
once per thread via a thread-local store.  DuckDB is not thread-safe across
connections sharing state, but thread-local connections are fully isolated.

Authentication
──────────────
DuckDB authenticates to OneLake using the same Service Principal credentials
stored in Key Vault.  The secret is registered in the DuckDB session with
CREATE OR REPLACE SECRET so that credential rotation takes effect on the next
process start without any code change.
"""

import logging
import threading

import duckdb
import pyarrow as pa

import config

log = logging.getLogger(__name__)

_thread_local = threading.local()

ROW_MARKER_UPSERT = 4   # 0=INSERT  1=UPDATE  2=DELETE  4=UPSERT


def _get_conn() -> duckdb.DuckDBPyConnection:
    """
    Returns a thread-local DuckDB in-memory connection with the Azure
    extension loaded and the Service Principal secret registered.
    Initialised once per thread.
    """
    if not hasattr(_thread_local, "conn"):
        conn = duckdb.connect(":memory:")
        conn.execute("INSTALL azure; LOAD azure;")
        conn.execute(f"""
            CREATE OR REPLACE SECRET fabric_sp (
                TYPE         AZURE,
                PROVIDER     SERVICE_PRINCIPAL,
                TENANT_ID    '{config.fabric_tenant_id()}',
                CLIENT_ID    '{config.fabric_client_id()}',
                CLIENT_SECRET '{config.fabric_client_secret()}',
                ACCOUNT_NAME 'onelake'
            );
        """)
        _thread_local.conn = conn
        log.debug("DuckDB Azure session initialised for thread.")
    return _thread_local.conn


def _abfss_uri(workspace_id: str, mirrored_db_id: str,
               table_folder: str, file_seq: int) -> str:
    """
    Builds the abfss:// URI for a Landing Zone Parquet file.

    Format:
        abfss://<workspace-id>@onelake.dfs.fabric.microsoft.com
               /<mirrored-db-id>/Files/LandingZone/<table_folder>/<seq>.parquet
    """
    filename = f"{file_seq:020d}.parquet"
    return (
        f"abfss://{workspace_id}@{config.ONELAKE_DFS}"
        f"/{mirrored_db_id}/Files/LandingZone/{table_folder}/{filename}"
    )


def add_upsert_marker(table: pa.Table) -> pa.Table:
    """
    Appends __rowMarker__ = 4 (UPSERT) to a PyArrow table.
    Called on every incremental batch; omitted on initial full loads.
    """
    return table.append_column(
        "__rowMarker__",
        pa.array([ROW_MARKER_UPSERT] * len(table), type=pa.int32()),
    )


def write(
    table: pa.Table,
    table_folder: str,
    file_seq: int,
) -> str:
    """
    Writes a PyArrow table as a Parquet file directly to the OneLake
    Landing Zone using DuckDB's Azure extension.

    Returns the abfss:// URI of the file written (for logging).

    No local file is created — DuckDB streams the columnar data
    directly to ADLS Gen2 over HTTPS.
    """
    workspace_id   = config.fabric_workspace_id()
    mirrored_db_id = config.fabric_mirrored_db_id()
    uri            = _abfss_uri(workspace_id, mirrored_db_id, table_folder, file_seq)

    conn = _get_conn()

    # Register the PyArrow table as a DuckDB relation, then COPY directly
    # to the remote URI.  DuckDB handles chunking, encoding, and the HTTPS
    # upload internally.
    conn.register("_batch", table)
    conn.execute(f"""
        COPY _batch
        TO   '{uri}'
        (FORMAT PARQUET, COMPRESSION '{config.PARQUET_COMPRESSION.upper()}')
    """)
    conn.unregister("_batch")

    size_hint = f"~{len(table) * table.num_columns * 8 / 1_048_576:.1f} MB uncompressed"
    log.info(f"  Written → {uri}  ({len(table):,} rows, {size_hint})")
    return uri
