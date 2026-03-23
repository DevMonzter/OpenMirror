"""
db/source.py
────────────
Opens connections to source databases, derives explicit PyArrow schemas from
SQL Server system tables, computes schema fingerprints for drift detection,
and extracts data in manageable chunks.

Explicit schema (vs. inference)
────────────────────────────────
Relying on ODBC to infer PyArrow types from the first batch is unreliable —
a batch of NULL values or a small sample can produce the wrong type, causing
type mismatches in later batches or in the Parquet file written to OneLake.

Instead, we query sys.columns + sys.types at the start of each table run to
build a deterministic pa.Schema.  Every batch is cast to that schema, so all
Parquet files for a table are structurally identical regardless of their data.

SQL Server → PyArrow type map
──────────────────────────────
    bigint          → int64
    int             → int32
    smallint        → int16
    tinyint         → int8
    bit             → bool_
    decimal/numeric → decimal128(precision, scale)
    float           → float64
    real            → float32
    money           → decimal128(19, 4)
    smallmoney      → decimal128(10, 4)
    char/varchar/text/nchar/nvarchar/ntext → string
    date            → date32
    time            → time64('us')
    datetime/smalldatetime/datetime2 → timestamp('us')
    datetimeoffset  → timestamp('us', tz='UTC')
    uniqueidentifier → string
    binary/varbinary/image/timestamp/rowversion → binary
    xml/json        → string
    (anything else) → string  (safe fallback, logged as warning)

Schema fingerprint
──────────────────
SHA-256 of the canonical column definition string (name:type:precision:scale:nullable
joined by |, sorted by column_id).  Stored in MetadataOpenMirroring.SchemaFingerprint.
If the live fingerprint differs from the stored value, pipeline.py triggers an
automatic reseed.

Full-load extraction: PK-range chunking
────────────────────────────────────────
CCI tables respond well to range predicates because the engine can eliminate
entire column segments that fall outside the range (segment elimination).

For full loads we:
  1. Find MIN and MAX of the first PK column
  2. Divide [min, max] into FullLoadChunks equal ranges
  3. Issue one bounded SELECT per range

Each chunk → one Parquet file.  Open Mirroring compacts files automatically.

Restriction: the first PK column must be numeric (int, bigint, etc.) for
even distribution.  Non-numeric PKs fall back to a single full-table scan
with a logged warning.

Incremental extraction: OFFSET/FETCH
─────────────────────────────────────
Appropriate for incremental runs because the filtered result set (rows changed
since the last watermark) is small — the re-scan cost per page is negligible.
"""

import hashlib
import logging
import math
from datetime import datetime

import pyarrow as pa
import pyodbc

import config

log = logging.getLogger(__name__)

# ── Numeric SQL types eligible for PK-range chunking ─────────────────────────
_NUMERIC_TYPES = frozenset({
    'bigint', 'int', 'smallint', 'tinyint',
    'float', 'real', 'decimal', 'numeric', 'money', 'smallmoney',
})


# ── Connection ─────────────────────────────────────────────────────────────────

def open_source_conn(source_database: str) -> pyodbc.Connection:
    return pyodbc.connect(config.sql_conn_str(source_database))


# ── SQL Server → PyArrow type mapping ─────────────────────────────────────────

def _sql_to_arrow(type_name: str, precision: int, scale: int) -> pa.DataType:
    t = type_name.lower()
    if   t == 'bigint':                           return pa.int64()
    elif t == 'int':                              return pa.int32()
    elif t == 'smallint':                         return pa.int16()
    elif t == 'tinyint':                          return pa.int8()
    elif t == 'bit':                              return pa.bool_()
    elif t in ('decimal', 'numeric'):             return pa.decimal128(precision or 18, scale or 0)
    elif t == 'float':                            return pa.float64()
    elif t == 'real':                             return pa.float32()
    elif t == 'money':                            return pa.decimal128(19, 4)
    elif t == 'smallmoney':                       return pa.decimal128(10, 4)
    elif t in ('char','varchar','text',
               'nchar','nvarchar','ntext'):       return pa.string()
    elif t == 'date':                             return pa.date32()
    elif t == 'time':                             return pa.time64('us')
    elif t in ('datetime','smalldatetime',
               'datetime2'):                      return pa.timestamp('us')
    elif t == 'datetimeoffset':                   return pa.timestamp('us', tz='UTC')
    elif t == 'uniqueidentifier':                 return pa.string()
    elif t in ('binary','varbinary','image',
               'timestamp','rowversion'):         return pa.binary()
    elif t in ('xml','json'):                     return pa.string()
    else:
        log.warning(f"    Unknown SQL type '{type_name}' — mapping to string.")
        return pa.string()


# ── Schema retrieval & fingerprint ────────────────────────────────────────────

def fetch_schema_and_fingerprint(
    conn: pyodbc.Connection,
    source_schema: str,
    source_table: str,
) -> tuple[pa.Schema, str]:
    """
    Queries sys.columns + sys.types for the table and returns:
        (pa.Schema, sha256_fingerprint)

    The schema is used to enforce uniform types across all Parquet batches.
    The fingerprint is compared with MetadataOpenMirroring.SchemaFingerprint
    to detect schema drift automatically.
    """
    cur = conn.cursor()
    cur.execute("""
        SELECT
            c.column_id,
            c.name,
            t.name          AS type_name,
            c.precision,
            c.scale,
            c.is_nullable
        FROM  sys.columns  c
        JOIN  sys.types    t  ON c.user_type_id = t.user_type_id
        WHERE c.object_id = OBJECT_ID(?)
        ORDER BY c.column_id
    """, f"{source_schema}.{source_table}")

    rows = cur.fetchall()
    if not rows:
        raise ValueError(
            f"No columns found for [{source_schema}].[{source_table}]. "
            "Check that the table exists and the service account has access."
        )

    fields      = []
    fp_parts    = []

    for col_id, name, type_name, precision, scale, is_nullable in rows:
        arrow_type = _sql_to_arrow(type_name, precision or 0, scale or 0)
        fields.append(pa.field(name, arrow_type, nullable=bool(is_nullable)))
        fp_parts.append(
            f"{col_id}:{name.lower()}:{type_name.lower()}:"
            f"{precision}:{scale}:{int(is_nullable)}"
        )

    schema      = pa.schema(fields)
    fingerprint = hashlib.sha256("|".join(fp_parts).encode()).hexdigest()
    return schema, fingerprint


# ── PyArrow table builder with explicit schema ────────────────────────────────

def _to_arrow(rows: list, schema: pa.Schema) -> pa.Table:
    """
    Converts a list of ODBC rows to a PyArrow Table using the explicit schema.
    Each column is cast individually so type mismatches surface as clean errors
    rather than silent inference surprises.
    """
    arrays = []
    for i, field in enumerate(schema):
        values = [row[i] for row in rows]
        try:
            arr = pa.array(values, type=field.type)
        except Exception as exc:
            log.warning(
                f"    Column '{field.name}' cast to {field.type} failed "
                f"({exc}) — falling back to string."
            )
            arr = pa.array(
                [str(v) if v is not None else None for v in values],
                type=pa.string(),
            )
        arrays.append(arr)
    return pa.Table.from_arrays(arrays, schema=schema)


# ── Full load: PK-range chunking ──────────────────────────────────────────────

def _first_pk_col(primary_key: str) -> str:
    """Returns the first (or only) column from a comma-separated PK string."""
    return primary_key.split(",")[0].strip()


def _pk_col_type(schema: pa.Schema, pk_col: str) -> pa.DataType | None:
    """Returns the PyArrow type of pk_col from the schema, or None if not found."""
    for field in schema:
        if field.name.lower() == pk_col.lower():
            return field.type
    return None


def _is_numeric_arrow_type(arrow_type: pa.DataType) -> bool:
    return pa.types.is_integer(arrow_type) or pa.types.is_floating(arrow_type)


def _pk_chunked_full_load(
    conn: pyodbc.Connection,
    source_schema: str,
    source_table: str,
    pk_col: str,
    n_chunks: int,
    schema: pa.Schema,
):
    """
    Generator for full loads on CCI tables.
    Splits the PK range into n_chunks equal bands and issues one bounded
    SELECT per band.  Each band → one PyArrow Table → one Parquet file.

    CCI benefit: each range query triggers segment elimination — the engine
    skips column segments whose min/max don't overlap the range, so only the
    relevant data is decompressed and read.  CPU and memory stay flat
    regardless of table size.

    Yields (pyarrow.Table, max_watermark | None).
    watermark is None when the table has no WatermarkCol.
    """
    cur = conn.cursor()
    cur.execute(
        f"SELECT MIN([{pk_col}]), MAX([{pk_col}]) "
        f"FROM [{source_schema}].[{source_table}] WITH (NOLOCK)"
    )
    row = cur.fetchone()
    if not row or row[0] is None:
        log.info("  Table is empty — nothing to load.")
        return

    pk_min, pk_max = row
    pk_range = pk_max - pk_min

    if pk_range == 0:
        n_chunks = 1   # single-value PK space

    chunk_size  = pk_range / n_chunks
    log.info(
        f"  Full load PK chunking: [{pk_col}] {pk_min} → {pk_max}  "
        f"({n_chunks} chunk(s), ~{chunk_size:,.0f} keys/chunk)"
    )

    for i in range(n_chunks):
        lo = pk_min + i * chunk_size
        hi = pk_min + (i + 1) * chunk_size

        if i < n_chunks - 1:
            sql = (
                f"SELECT * FROM [{source_schema}].[{source_table}] WITH (NOLOCK) "
                f"WHERE [{pk_col}] >= ? AND [{pk_col}] < ? "
                f"ORDER BY [{pk_col}]"
            )
            params = (lo, hi)
        else:
            # Final chunk: use <= to capture the exact max value
            sql = (
                f"SELECT * FROM [{source_schema}].[{source_table}] WITH (NOLOCK) "
                f"WHERE [{pk_col}] >= ? AND [{pk_col}] <= ? "
                f"ORDER BY [{pk_col}]"
            )
            params = (lo, pk_max)

        cur.execute(sql, params)
        rows = cur.fetchall()

        if not rows:
            log.info(f"  Chunk {i + 1}/{n_chunks}: empty — skipped.")
            continue

        log.info(f"  Chunk {i + 1}/{n_chunks}: {len(rows):,} rows")
        yield _to_arrow(rows, schema), None   # no watermark for full loads


def _full_scan(
    conn: pyodbc.Connection,
    source_schema: str,
    source_table: str,
    schema: pa.Schema,
):
    """
    Fallback for full loads when chunking is not possible (non-numeric PK or
    FullLoadChunks is NULL).  Fetches the entire table in one query.
    Only suitable for small tables.
    """
    log.warning(
        "  Strategy: SINGLE FULL SCAN — consider setting FullLoadChunks "
        "or using a numeric PK column for large tables."
    )
    cur = conn.cursor()
    cur.execute(
        f"SELECT * FROM [{source_schema}].[{source_table}] WITH (NOLOCK)"
    )
    rows = cur.fetchall()
    if rows:
        yield _to_arrow(rows, schema), None


# ── Incremental load: OFFSET/FETCH ────────────────────────────────────────────

def _incremental_batches(
    conn: pyodbc.Connection,
    source_schema: str,
    source_table: str,
    watermark_col: str,
    last_watermark: datetime,
    batch_size: int,
    schema: pa.Schema,
):
    """
    Generator for incremental runs.
    Fetches rows WHERE watermark_col > last_watermark, paged with OFFSET/FETCH.
    Appropriate here because the incremental result set is small by definition.

    Yields (pyarrow.Table, max_watermark_in_batch).
    """
    cur = conn.cursor()
    cur.execute(
        f"SELECT COUNT(*) FROM [{source_schema}].[{source_table}] WITH (NOLOCK) "
        f"WHERE [{watermark_col}] > ?",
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
        cur.execute(
            f"SELECT * FROM [{source_schema}].[{source_table}] WITH (NOLOCK) "
            f"WHERE [{watermark_col}] > ? "
            f"ORDER BY [{watermark_col}] "
            f"OFFSET {offset} ROWS FETCH NEXT {batch_size} ROWS ONLY",
            (last_watermark,),
        )
        rows = cur.fetchall()
        if not rows:
            break

        log.info(f"  Batch {i + 1}/{num_batches}: {len(rows):,} rows")
        arrow_tbl = _to_arrow(rows, schema)

        # Max watermark in this batch — NULL values produce None in Python,
        # which we exclude (they carry no watermark information)
        wm_vals = [v for v in arrow_tbl[watermark_col].to_pylist() if v is not None]
        max_wm  = max(wm_vals) if wm_vals else last_watermark
        if not isinstance(max_wm, datetime):
            max_wm = datetime.fromisoformat(str(max_wm))

        yield arrow_tbl, max_wm


# ── Public interface ───────────────────────────────────────────────────────────

def extract_batches(
    conn: pyodbc.Connection,
    source_schema: str,
    source_table: str,
    primary_key: str,
    watermark_col: str | None,
    last_watermark: datetime | None,
    batch_size: int,
    full_load_chunks: int | None,
    schema: pa.Schema,
):
    """
    Unified entry point called by pipeline.py.

    Dispatches to the correct strategy:
        last_watermark is None  →  full load (PK-range chunks or single scan)
        last_watermark is set   →  incremental OFFSET/FETCH

    watermark_col may be None for tables with LoadType='Full' — in that case
    the full-load path is always taken and max_watermark is always None.
    schema is the explicit PyArrow schema derived from sys.columns.
    """
    if last_watermark is None:
        # ── Full load ──────────────────────────────────────────────────────────
        pk_col     = _first_pk_col(primary_key)
        pk_type    = _pk_col_type(schema, pk_col)
        can_chunk  = (
            full_load_chunks is not None
            and pk_type is not None
            and _is_numeric_arrow_type(pk_type)
        )

        if can_chunk:
            log.info(
                f"  Strategy: PK-RANGE CHUNKING  "
                f"(pk_col={pk_col}, chunks={full_load_chunks})"
            )
            yield from _pk_chunked_full_load(
                conn, source_schema, source_table,
                pk_col, full_load_chunks, schema,
            )
        else:
            if full_load_chunks is not None and pk_type is not None:
                log.warning(
                    f"  PK column '{pk_col}' is type {pk_type} (non-numeric) — "
                    "cannot chunk evenly.  Falling back to single full scan."
                )
            yield from _full_scan(conn, source_schema, source_table, schema)
    else:
        # ── Incremental run ────────────────────────────────────────────────────
        log.info("  Strategy: INCREMENTAL OFFSET/FETCH")
        yield from _incremental_batches(
            conn, source_schema, source_table,
            watermark_col, last_watermark, batch_size, schema,
        )
