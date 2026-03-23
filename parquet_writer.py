"""
onelake/parquet_writer.py
─────────────────────────
Writes Parquet files directly to the OneLake Landing Zone using DuckDB's
Azure extension — no local staging file required.

Why DuckDB instead of pyarrow
──────────────────────────────
pyarrow writes to a local path then a second step uploads via the ADLS SDK.
DuckDB's Azure extension writes directly to ADLS Gen2 (and therefore OneLake)
over HTTPS in a single pass, using its own highly optimised columnar serialiser.

The explicit PyArrow schema built from sys.columns in source.py is embedded
in the PyArrow table before it arrives here, so DuckDB inherits the correct
column types when it serialises to Parquet.  All files for a given table are
structurally identical.

DuckDB session
──────────────
Thread-local: one in-memory DuckDB connection per worker thread, initialised
on first use.  DuckDB connections are not thread-safe when shared; thread-local
instances are fully isolated.

Parquet file compaction
────────────────────────
Open Mirroring compacts Landing Zone files automatically using Delta Lake's
V-Order optimisation.  There is no need to combine files on the client side —
the engine handles it.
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
    extension loaded and the OneLake Service Principal registered.
    Initialised once per thread.
    """
    if not hasattr(_thread_local, "conn"):
        conn = duckdb.connect(":memory:")
        conn.execute("INSTALL azure; LOAD azure;")
        conn.execute(f"""
            CREATE OR REPLACE SECRET fabric_sp (
                TYPE          AZURE,
                PROVIDER      SERVICE_PRINCIPAL,
                TENANT_ID     '{config.fabric_tenant_id()}',
                CLIENT_ID     '{config.fabric_client_id()}',
                CLIENT_SECRET '{config.fabric_client_secret()}',
                ACCOUNT_NAME  'onelake'
            );
        """)
        _thread_local.conn = conn
        log.debug("DuckDB Azure session initialised for thread.")
    return _thread_local.conn


def _abfss_uri(table_folder: str, file_seq: int) -> str:
    """
    Builds the abfss:// URI for a Landing Zone Parquet file.
        abfss://<workspace-id>@onelake.dfs.fabric.microsoft.com
               /<mirrored-db-id>/Files/LandingZone/<table_folder>/<seq>.parquet
    """
    return (
        f"abfss://{config.fabric_workspace_id()}@{config.ONELAKE_DFS}"
        f"/{config.fabric_mirrored_db_id()}"
        f"/Files/LandingZone/{table_folder}/{file_seq:020d}.parquet"
    )


def add_upsert_marker(table: pa.Table) -> pa.Table:
    """
    Appends __rowMarker__ = 4 (UPSERT) to a PyArrow table.
    Called on every incremental batch; omitted on full loads.
    """
    return table.append_column(
        "__rowMarker__",
        pa.array([ROW_MARKER_UPSERT] * len(table), type=pa.int32()),
    )


def write(table: pa.Table, table_folder: str, file_seq: int) -> None:
    """
    Writes a PyArrow table as a Parquet file directly to the OneLake
    Landing Zone using DuckDB's Azure extension.

    The PyArrow table carries an explicit schema derived from sys.columns,
    so the Parquet file's column types are deterministic and uniform across
    all batches for the same table.
    """
    uri  = _abfss_uri(table_folder, file_seq)
    conn = _get_conn()

    conn.register("_batch", table)
    conn.execute(f"""
        COPY _batch
        TO   '{uri}'
        (FORMAT PARQUET, COMPRESSION '{config.PARQUET_COMPRESSION.upper()}')
    """)
    conn.unregister("_batch")

    log.info(
        f"  Written → …/LandingZone/{table_folder}/{file_seq:020d}.parquet  "
        f"({len(table):,} rows)"
    )
