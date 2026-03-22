"""
onelake/parquet_writer.py
─────────────────────────
Serialises PyArrow Tables to Parquet files for upload to the Landing Zone.

__rowMarker__ column
────────────────────
Open Mirroring uses a special integer column to determine how each row should
be applied to the target Delta table:

    0  →  INSERT
    1  →  UPDATE
    2  →  DELETE
    4  →  UPSERT  (insert if key absent, update if key present)

For watermark-based replication we cannot reliably distinguish inserts from
updates, so we always write UPSERT (4) on incremental runs.  Open Mirroring
resolves this correctly using the primary key declared in _metadata.json.

On the initial full load the column is omitted entirely — Open Mirroring
treats its absence as a pure INSERT, which is more efficient.
"""

import logging
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

import config

log = logging.getLogger(__name__)

ROW_MARKER_UPSERT = 4   # INSERT if key absent, UPDATE if key present


def add_upsert_marker(table: pa.Table) -> pa.Table:
    """
    Appends a __rowMarker__ = 4 (UPSERT) column to the table.
    Called on every incremental batch; skipped on the initial full load.
    """
    return table.append_column(
        "__rowMarker__",
        pa.array([ROW_MARKER_UPSERT] * len(table), type=pa.int32()),
    )


def write(table: pa.Table, path: Path) -> None:
    """
    Writes a PyArrow Table to a Parquet file at the given path.
    Compression is read from config (default: snappy).
    Logs row count and file size for observability.
    """
    pq.write_table(table, path, compression=config.PARQUET_COMPRESSION)
    log.info(
        f"  Staged {path.name}  "
        f"({len(table):,} rows, {path.stat().st_size / 1_048_576:.2f} MB)"
    )
