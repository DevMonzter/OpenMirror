"""
db/source.py
────────────
Opens connections to source databases and extracts data in manageable chunks.

NULL watermark handling
───────────────────────
Some rows have NULL in the watermark column (_LastUpdatetime).  Comparing
NULL with > or >= always evaluates to UNKNOWN in SQL, so those rows would be
silently dropped from every query.

We avoid this by wrapping every reference to the watermark column with ISNULL:
    ISNULL([_LastUpdatetime], '1900-01-01')

The sentinel date ('1900-01-01' by default, configurable per table in
NullWatermarkSentinel) ensures NULL rows sort first and are captured in the
very first chunk of a full load.  The sentinel value is read from the
metadata row — the script never hardcodes it.

Two extraction strategies
─────────────────────────

INCREMENTAL runs  (WatermarkValue is set)
    OFFSET/FETCH paging.  Incremental result sets are small, so the re-scan
    cost per page is negligible.

INITIAL / RESEED full loads  (WatermarkValue is NULL)
    DATE-RANGE CHUNKING.  Issues one bounded WHERE query per time window.
    Each chunk is an independent, small CCI batch-mode scan.  CPU and memory
    stay flat regardless of table size.  The chunk window is read from
    InitialLoadChunkDays in the metadata row.
"""

import logging
from datetime import datetime, timedelta

import pyarrow as pa
import pyodbc

import config

log = logging.getLogger(__name__)


# ── Connection ─────────────────────────────────────────────────────────────────

def _conn_str(database: str) -> str:
    return (
        f"DRIVER={config.SQL_DRIVER};"
        f"SERVER={config.SQL_SERVER};"
        f"DATABASE={database};"
        "Trusted_Connection=yes;"
        "Encrypt=yes;TrustServerCertificate=yes;"
    )


def open_source_conn(source_database: str) -> pyodbc.Connection:
    return pyodbc.connect(_conn_str(source_database))


# ── Watermark column helper ────────────────────────────────────────────────────

def _wm(watermark_col: str, sentinel: str) -> str:
    """
    Returns a SQL expression that replaces NULL in watermark_col with the
    sentinel date, e.g.:  ISNULL([_LastUpdatetime], '1900-01-01')

    Used everywhere the watermark column appears in a WHERE clause, ORDER BY,
    or MIN/MAX aggregation so that NULL rows are never silently excluded.
    """
    return f"ISNULL([{watermark_col}], '{sentinel}')"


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
    """
    Returns the maximum non-NULL watermark value from a batch.
    NULL values in the source become None in Python — we exclude them here
    because the sentinel is only for SQL-side filtering; we never persist
    '1900-01-01' as a real watermark value in mirror_state.
    """
    vals = [v for v in arrow_table[watermark_col].to_pylist() if v is not None]
    if not vals:
        return datetime(1900, 1, 1)
    wm = max(vals)
    return wm if isinstance(wm, datetime) else datetime.fromisoformat(str(wm))


# ── Initial load: date-range chunking ─────────────────────────────────────────

def _get_watermark_bounds(
    conn: pyodbc.Connection,
    source_schema: str,
    source_table: str,
    watermark_col: str,
    sentinel: str,
) -> tuple:
    """
    Returns (min_watermark, max_watermark) across the whole table,
    using ISNULL so that NULL rows map to the sentinel and are included.
    Returns (None, None) if the table is empty.
    """
    wm = _wm(watermark_col, sentinel)
    cur = conn.cursor()
    cur.execute(f"""
        SELECT MIN({wm}), MAX({wm})
        FROM   [{source_schema}].[{source_table}] WITH (NOLOCK)
    """)
    row = cur.fetchone()
    return (row[0], row[1]) if row and row[0] is not None else (None, None)


def _chunked_full_load(
    conn: pyodbc.Connection,
    source_schema: str,
    source_table: str,
    watermark_col: str,
    sentinel: str,
    chunk_days: int,
):
    """
    Generator for initial / reseed full loads.
    Divides the table's watermark range into windows of chunk_days days and
    issues one bounded SELECT per window.

    Yields (pyarrow.Table, max_watermark_in_chunk).

    NULL rows in watermark_col are mapped to the sentinel via ISNULL, so they
    land in the first chunk (sentinel sorts before all real dates) and are
    never dropped.
    """
    col_names = _column_names(conn, source_schema, source_table)
    wm        = _wm(watermark_col, sentinel)

    min_wm, max_wm = _get_watermark_bounds(
        conn, source_schema, source_table, watermark_col, sentinel
    )
    if min_wm is None:
        log.info("  Table is empty — nothing to load.")
        return

    if not isinstance(min_wm, datetime):
        min_wm = datetime.fromisoformat(str(min_wm))
    if not isinstance(max_wm, datetime):
        max_wm = datetime.fromisoformat(str(max_wm))

    chunk_delta  = timedelta(days=chunk_days)
    chunk_start  = min_wm
    chunk_number = 0
    total_days   = max(1, (max_wm - min_wm).days + 1)
    total_chunks = -(-total_days // chunk_days)   # ceiling division

    log.info(
        f"  Full load: {min_wm.date()} → {max_wm.date()}  "
        f"({total_days} days, {total_chunks} chunk(s) of {chunk_days} days)  "
        f"NULL rows mapped to sentinel '{sentinel}'"
    )

    cur = conn.cursor()

    while chunk_start <= max_wm:
        chunk_end    = chunk_start + chunk_delta
        chunk_number += 1
        is_last      = (chunk_end > max_wm)

        if is_last:
            sql    = f"""
                SELECT *
                FROM   [{source_schema}].[{source_table}] WITH (NOLOCK)
                WHERE  {wm} >= ? AND {wm} <= ?
                ORDER  BY {wm}
            """
            params = (chunk_start, max_wm)
        else:
            sql    = f"""
                SELECT *
                FROM   [{source_schema}].[{source_table}] WITH (NOLOCK)
                WHERE  {wm} >= ? AND {wm} < ?
                ORDER  BY {wm}
            """
            params = (chunk_start, chunk_end)

        cur.execute(sql, params)
        rows = cur.fetchall()

        end_label = max_wm.date() if is_last else chunk_end.date()
        if rows:
            log.info(
                f"  Chunk {chunk_number}/{total_chunks}: "
                f"{chunk_start.date()} → {end_label}  ({len(rows):,} rows)"
            )
            arrow_tbl = _to_arrow(rows, col_names)
            yield arrow_tbl, _max_watermark(arrow_tbl, watermark_col)
        else:
            log.info(
                f"  Chunk {chunk_number}/{total_chunks}: "
                f"{chunk_start.date()} → {end_label}  (empty — skipped)"
            )

        chunk_start = chunk_end


# ── Incremental load: OFFSET/FETCH paging ─────────────────────────────────────

def _incremental_batches(
    conn: pyodbc.Connection,
    source_schema: str,
    source_table: str,
    watermark_col: str,
    sentinel: str,
    last_watermark: datetime,
    batch_size: int,
):
    """
    Generator for incremental runs.
    Fetches rows WHERE ISNULL(watermark_col, sentinel) > last_watermark.

    Note: because NULL rows map to the sentinel ('1900-01-01') which is always
    less than any real last_watermark, they will never appear in incremental
    runs — they were already captured in the initial load.  This is correct
    behaviour: a row whose _LastUpdatetime is NULL has not been updated since
    the initial load.

    Yields (pyarrow.Table, max_watermark_in_batch).
    """
    import math
    col_names = _column_names(conn, source_schema, source_table)
    wm        = _wm(watermark_col, sentinel)

    cur = conn.cursor()
    cur.execute(
        f"SELECT COUNT(*) FROM [{source_schema}].[{source_table}]"
        f" WITH (NOLOCK) WHERE {wm} > ?",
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
            WHERE  {wm} > ?
            ORDER  BY {wm}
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
    sentinel: str,
    last_watermark: datetime | None,
    batch_size: int,
    initial_load_chunk_days: int | None,
):
    """
    Unified entry point called by pipeline.py.

    Dispatches to the correct strategy:
        last_watermark is None  →  full load via date-range chunking
        last_watermark is set   →  incremental via OFFSET/FETCH paging

    sentinel is the NullWatermarkSentinel value from the metadata row
    (default '1900-01-01') and is passed through to all SQL expressions
    via ISNULL([watermark_col], sentinel).
    """
    if last_watermark is None:
        if initial_load_chunk_days:
            log.info(
                f"  Strategy: DATE-RANGE CHUNKING  "
                f"(chunk_days={initial_load_chunk_days}, null_sentinel='{sentinel}')"
            )
            yield from _chunked_full_load(
                conn, source_schema, source_table,
                watermark_col, sentinel, initial_load_chunk_days,
            )
        else:
            log.warning(
                "  Strategy: SINGLE FULL SCAN  "
                "(InitialLoadChunkDays is NULL — consider setting it for large tables)"
            )
            col_names = _column_names(conn, source_schema, source_table)
            wm        = _wm(watermark_col, sentinel)
            cur       = conn.cursor()
            cur.execute(f"""
                SELECT * FROM [{source_schema}].[{source_table}] WITH (NOLOCK)
                ORDER BY {wm}
            """)
            rows = cur.fetchall()
            if rows:
                arrow_tbl = _to_arrow(rows, col_names)
                yield arrow_tbl, _max_watermark(arrow_tbl, watermark_col)
    else:
        log.info(
            f"  Strategy: INCREMENTAL OFFSET/FETCH  "
            f"(null_sentinel='{sentinel}')"
        )
        yield from _incremental_batches(
            conn, source_schema, source_table,
            watermark_col, sentinel, last_watermark, batch_size,
        )
