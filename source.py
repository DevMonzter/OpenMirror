"""
db/source.py
────────────
Opens connections to source databases and extracts data in manageable chunks.

Two extraction strategies
─────────────────────────

INCREMENTAL runs  (WatermarkValue is set)
    Uses OFFSET/FETCH paging ordered by the watermark column.  Incremental
    result sets are small by definition, so OFFSET/FETCH is appropriate —
    the re-scan cost at each page is negligible when the filtered set is modest.

INITIAL / RESEED full loads  (WatermarkValue is NULL)
    Uses DATE-RANGE CHUNKING instead of OFFSET/FETCH.

    Why OFFSET/FETCH is the wrong tool for large initial loads
    ──────────────────────────────────────────────────────────
    A query like:
        SELECT * FROM [abc].[dbo].[SalesFact]
        ORDER BY [_LastUpdatetime]
        OFFSET 5000000 ROWS FETCH NEXT 500000 ROWS ONLY

    does NOT skip the first 5 million rows cheaply.  SQL Server must scan and
    sort all rows up to the offset before returning the page.  On a 100 GB CCI
    table this means each subsequent page is progressively more expensive —
    1 000 pages becomes far more work than a single full-table scan.

    Date-range chunks instead issue independent bounded queries:
        SELECT * FROM [abc].[dbo].[SalesFact]
        WHERE [_LastUpdatetime] >= @start AND [_LastUpdatetime] < @end

    Each chunk is a genuinely isolated scan.  SQL Server executes it in CCI
    batch mode, releases the memory, and starts fresh for the next range.
    CPU and memory stay flat across the entire load regardless of table size.

    The chunk window (days) is read from InitialLoadChunkDays in the metadata
    table, so it can be tuned per table without any code change.

WITH (NOLOCK)
─────────────
Used throughout.  CCI tables are already read-optimised and we tolerate
reading in-flight rows — any such rows will be captured on the next
incremental run.
"""

import logging
from datetime import datetime, timedelta

import pyarrow as pa
import pyodbc

import config

log = logging.getLogger(__name__)


# ── Connection ─────────────────────────────────────────────────────────────────

def _conn_str(database: str) -> str:
    """
    Builds an Integrated Security connection string for an on-prem source database.
    TrustServerCertificate=yes handles self-signed on-prem TLS certificates.
    """
    return (
        f"DRIVER={config.SQL_DRIVER};"
        f"SERVER={config.SQL_SERVER};"
        f"DATABASE={database};"
        "Trusted_Connection=yes;"
        "Encrypt=yes;TrustServerCertificate=yes;"
    )


def open_source_conn(source_database: str) -> pyodbc.Connection:
    """
    Opens a connection to the database named in MetadataOpenMirroring.SourceDatabase.
    The caller supplies the value directly — nothing is derived from other fields.
    """
    return pyodbc.connect(_conn_str(source_database))


# ── Shared helpers ─────────────────────────────────────────────────────────────

def _column_names(conn: pyodbc.Connection,
                  source_schema: str, source_table: str) -> list[str]:
    cur = conn.cursor()
    cur.execute(f"SELECT TOP 0 * FROM [{source_schema}].[{source_table}]")
    return [d[0] for d in cur.description]


def _to_arrow(rows: list, col_names: list[str]) -> pa.Table:
    col_data = {col: [r[j] for r in rows] for j, col in enumerate(col_names)}
    return pa.Table.from_pydict(col_data)


def _max_watermark(arrow_table: pa.Table, watermark_col: str) -> datetime:
    vals = [v for v in arrow_table[watermark_col].to_pylist() if v is not None]
    wm   = max(vals)
    return wm if isinstance(wm, datetime) else datetime.fromisoformat(str(wm))


# ── Initial load: date-range chunking ─────────────────────────────────────────

def _get_watermark_bounds(
    conn: pyodbc.Connection,
    source_schema: str,
    source_table: str,
    watermark_col: str,
) -> tuple[datetime | None, datetime | None]:
    """
    Returns (min_watermark, max_watermark) for the full table.
    Returns (None, None) if the table is empty.
    """
    cur = conn.cursor()
    cur.execute(f"""
        SELECT MIN([{watermark_col}]), MAX([{watermark_col}])
        FROM   [{source_schema}].[{source_table}] WITH (NOLOCK)
    """)
    row = cur.fetchone()
    return (row[0], row[1]) if row and row[0] is not None else (None, None)


def _chunked_full_load(
    conn: pyodbc.Connection,
    source_schema: str,
    source_table: str,
    watermark_col: str,
    chunk_days: int,
):
    """
    Generator for initial / reseed full loads.
    Divides the table's watermark range into windows of `chunk_days` days and
    issues one bounded SELECT per window.

    Yields (pyarrow.Table, max_watermark_in_chunk).

    Each query is of the form:
        WHERE watermark_col >= @start AND watermark_col < @end
    (the final chunk uses <= to include the exact max value.)

    This keeps SQL Server CPU and memory flat regardless of table size because
    each chunk is a small, independent batch-mode CCI scan with no sort overhead.
    """
    col_names = _column_names(conn, source_schema, source_table)

    min_wm, max_wm = _get_watermark_bounds(conn, source_schema, source_table,
                                            watermark_col)
    if min_wm is None:
        log.info("  Table is empty — nothing to load.")
        return

    # Normalise to datetime in case the driver returns date or other type
    if not isinstance(min_wm, datetime):
        min_wm = datetime.fromisoformat(str(min_wm))
    if not isinstance(max_wm, datetime):
        max_wm = datetime.fromisoformat(str(max_wm))

    chunk_delta  = timedelta(days=chunk_days)
    chunk_start  = min_wm
    chunk_number = 0

    # Calculate total number of chunks for progress logging
    total_days   = max(1, (max_wm - min_wm).days + 1)
    total_chunks = -(-total_days // chunk_days)   # ceiling division

    log.info(
        f"  Full load: {min_wm.date()} → {max_wm.date()}  "
        f"({total_days} days, {total_chunks} chunk(s) of {chunk_days} days each)"
    )

    cur = conn.cursor()

    while chunk_start <= max_wm:
        chunk_end    = chunk_start + chunk_delta
        chunk_number += 1
        is_last      = (chunk_end > max_wm)

        # Use <= on the final chunk to capture the exact max value
        if is_last:
            sql = f"""
                SELECT *
                FROM   [{source_schema}].[{source_table}] WITH (NOLOCK)
                WHERE  [{watermark_col}] >= ? AND [{watermark_col}] <= ?
                ORDER  BY [{watermark_col}]
            """
            params = (chunk_start, max_wm)
        else:
            sql = f"""
                SELECT *
                FROM   [{source_schema}].[{source_table}] WITH (NOLOCK)
                WHERE  [{watermark_col}] >= ? AND [{watermark_col}] < ?
                ORDER  BY [{watermark_col}]
            """
            params = (chunk_start, chunk_end)

        cur.execute(sql, params)
        rows = cur.fetchall()

        if rows:
            log.info(
                f"  Chunk {chunk_number}/{total_chunks}: "
                f"{chunk_start.date()} → "
                f"{(max_wm if is_last else chunk_end).date()}  "
                f"({len(rows):,} rows)"
            )
            arrow_tbl = _to_arrow(rows, col_names)
            yield arrow_tbl, _max_watermark(arrow_tbl, watermark_col)
        else:
            log.info(
                f"  Chunk {chunk_number}/{total_chunks}: "
                f"{chunk_start.date()} → "
                f"{(max_wm if is_last else chunk_end).date()}  (empty — skipped)"
            )

        chunk_start = chunk_end


# ── Incremental load: OFFSET/FETCH paging ─────────────────────────────────────

def _incremental_batches(
    conn: pyodbc.Connection,
    source_schema: str,
    source_table: str,
    watermark_col: str,
    last_watermark: datetime,
    batch_size: int,
):
    """
    Generator for incremental runs.
    Fetches rows WHERE watermark_col > last_watermark, paged with OFFSET/FETCH.

    OFFSET/FETCH is appropriate here because incremental result sets are small
    by definition (rows changed since the last daily run).  The re-scan cost
    per page is negligible at this scale.

    Yields (pyarrow.Table, max_watermark_in_batch).
    """
    import math
    col_names = _column_names(conn, source_schema, source_table)

    cur = conn.cursor()
    cur.execute(
        f"SELECT COUNT(*) FROM [{source_schema}].[{source_table}]"
        f" WITH (NOLOCK) WHERE [{watermark_col}] > ?",
        (last_watermark,),
    )
    total_rows = cur.fetchone()[0]

    if total_rows == 0:
        log.info("  No new or changed rows found.")
        return

    num_batches = math.ceil(total_rows / batch_size)
    log.info(
        f"  {total_rows:,} changed rows "
        f"→ {num_batches} batch(es) of up to {batch_size:,}"
    )

    for i in range(num_batches):
        offset = i * batch_size
        cur.execute(f"""
            SELECT *
            FROM   [{source_schema}].[{source_table}] WITH (NOLOCK)
            WHERE  [{watermark_col}] > ?
            ORDER  BY [{watermark_col}]
            OFFSET {offset} ROWS
            FETCH  NEXT {batch_size} ROWS ONLY
        """, (last_watermark,))
        rows = cur.fetchall()
        if not rows:
            break

        log.info(f"  Batch {i + 1}/{num_batches}: {len(rows):,} rows")
        arrow_tbl = _to_arrow(rows, col_names)
        yield arrow_tbl, _max_watermark(arrow_tbl, watermark_col)


# ── Public interface ───────────────────────────────────────────────────────────

def extract_batches(
    conn: pyodbc.Connection,
    source_schema: str,
    source_table: str,
    watermark_col: str,
    last_watermark: datetime | None,
    batch_size: int,
    initial_load_chunk_days: int | None,
):
    """
    Unified entry point called by pipeline.py.

    Dispatches to the correct strategy based on whether this is a full load
    or an incremental run:

        last_watermark is None  →  full load via date-range chunking
        last_watermark is set   →  incremental via OFFSET/FETCH paging

    initial_load_chunk_days is only used for full loads.  If None, falls back
    to a single full-table scan (only appropriate for small tables).
    """
    if last_watermark is None:
        # ── Full load ──────────────────────────────────────────────────────────
        if initial_load_chunk_days:
            log.info(
                f"  Strategy: DATE-RANGE CHUNKING  "
                f"(chunk_days={initial_load_chunk_days})"
            )
            yield from _chunked_full_load(
                conn, source_schema, source_table,
                watermark_col, initial_load_chunk_days,
            )
        else:
            # Fallback: single scan — only suitable for small tables
            log.warning(
                "  Strategy: SINGLE FULL SCAN  "
                "(InitialLoadChunkDays is NULL — consider setting it for large tables)"
            )
            col_names = _column_names(conn, source_schema, source_table)
            cur = conn.cursor()
            cur.execute(f"""
                SELECT * FROM [{source_schema}].[{source_table}] WITH (NOLOCK)
                ORDER BY [{watermark_col}]
            """)
            rows = cur.fetchall()
            if rows:
                arrow_tbl = _to_arrow(rows, col_names)
                yield arrow_tbl, _max_watermark(arrow_tbl, watermark_col)
    else:
        # ── Incremental run ────────────────────────────────────────────────────
        log.info("  Strategy: INCREMENTAL OFFSET/FETCH paging")
        yield from _incremental_batches(
            conn, source_schema, source_table,
            watermark_col, last_watermark, batch_size,
        )
