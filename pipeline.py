"""
pipeline.py
───────────
Orchestrates the end-to-end replication of a single table.

Each call to run_table() is self-contained and opens its own database
connections, making it safe to call concurrently from a ThreadPoolExecutor.

Data flow
─────────
    SQL Server  ──pyodbc──►  PyArrow Table  ──DuckDB──►  OneLake Landing Zone
                                                          (abfss:// direct write)

No local staging file is created.  DuckDB's Azure extension writes each
Parquet batch directly to OneLake over HTTPS in a single operation.

Control flow
────────────
    1.  LoadType = 'Full'   →  auto-reseed on every run  (gap warning if slow)
    2.  NeedsReseed = 1     →  operator-triggered reseed  (schema drift)
    3.  WatermarkValue NULL →  initial full load via date-range chunking
    4.  WatermarkValue set  →  incremental OFFSET/FETCH on changed rows only
"""

import logging
import time
from datetime import datetime
from pathlib import Path

import pyodbc

import config
from db import source as src
from db import state_store as state
from onelake import landing_zone as lz
from onelake import parquet_writer as pw

log = logging.getLogger(__name__)


def run_table(table_def: dict) -> None:
    """
    Mirrors a single table end-to-end.

    Opens its own state-store connection — thread-safe, no shared state.
    DuckDB connections are managed per-thread inside parquet_writer.py.

    table_def keys (verbatim from MetadataOpenMirroring, snake_case mapped):
        table_key                "abc.dbo.SalesFact"
        source_database          "abc"
        source_schema            "dbo"
        source_table             "SalesFact"
        primary_key              "SalesKey"
        watermark_col            "_LastUpdatetime"
        null_watermark_sentinel  "1900-01-01"
        initial_load_chunk_days  30
        load_type                'Full' | 'Incremental'
        watermark_value          datetime | None
        file_seq                 int
        needs_reseed             bool
        last_run_duration_seconds int | None
    """
    table_key               = table_def["table_key"]
    source_database         = table_def["source_database"]
    source_schema           = table_def["source_schema"]
    source_table            = table_def["source_table"]
    pk_list                 = [k.strip() for k in table_def["primary_key"].split(",")]
    wm_col                  = table_def["watermark_col"]
    sentinel                = str(table_def["null_watermark_sentinel"])
    initial_load_chunk_days = table_def["initial_load_chunk_days"]
    load_type               = table_def["load_type"]   # 'Full' | 'Incremental'
    last_wm                 = table_def["watermark_value"]
    next_seq                = (table_def["file_seq"] or 0) + 1
    needs_reseed            = bool(table_def["needs_reseed"])
    prev_duration           = table_def["last_run_duration_seconds"]
    table_folder            = table_key

    run_start  = time.perf_counter()
    state_conn = state.open_state_conn()

    log.info(
        f"┌── {table_key}  "
        f"[{source_database}].[{source_schema}].[{source_table}]  "
        f"load_type={load_type}  reseed={needs_reseed}"
    )

    try:
        # ── 1. Full daily reload: auto-trigger reseed ─────────────────────────
        if load_type == 'Full':
            if prev_duration and prev_duration > config.FULL_LOAD_GAP_WARN_SECONDS:
                log.warning(
                    f"  [GAP WARNING] {table_key} has LoadType='Full' but "
                    f"the previous run took {prev_duration}s, which exceeds the "
                    f"{config.FULL_LOAD_GAP_WARN_SECONDS}s gap tolerance.  "
                    f"Consider switching LoadType to 'Incremental'."
                )
            needs_reseed = True

        # ── 2. Reseed: purge Landing Zone, reset state ────────────────────────
        if needs_reseed:
            log.info("  [RESEED] Purging Landing Zone …")
            lz.purge_folder(table_folder)
            state.reset_for_reseed(state_conn, table_key)
            last_wm  = None
            next_seq = 1
            log.info("  [RESEED] State reset — proceeding with full load.")

        # ── 3. Ensure _metadata.json ──────────────────────────────────────────
        lz.ensure_metadata_json(table_folder, pk_list)

        # ── 4. Extract and write directly to OneLake via DuckDB ──────────────
        is_initial_load = (last_wm is None)
        log.info(
            f"  Mode: {'INITIAL FULL LOAD' if is_initial_load else 'INCREMENTAL'}"
            + ("" if is_initial_load else f"  [{wm_col}] > {last_wm.isoformat()}")
        )

        src_conn       = src.open_source_conn(source_database)
        files_written  = 0
        rows_processed = 0
        latest_wm: datetime | None = last_wm

        try:
            for arrow_batch, batch_max_wm in src.extract_batches(
                conn=src_conn,
                source_schema=source_schema,
                source_table=source_table,
                watermark_col=wm_col,
                sentinel=sentinel,
                last_watermark=last_wm,
                batch_size=config.BATCH_SIZE,
                initial_load_chunk_days=initial_load_chunk_days,
            ):
                # Incremental → add UPSERT marker; initial load → omit it
                if not is_initial_load:
                    arrow_batch = pw.add_upsert_marker(arrow_batch)

                # DuckDB writes directly to OneLake — no local file created
                pw.write(arrow_batch, table_folder, next_seq)

                rows_processed += len(arrow_batch)
                files_written  += 1
                latest_wm       = batch_max_wm
                duration_so_far = int(time.perf_counter() - run_start)

                # Commit progress after every successful remote write
                state.save_batch_success(
                    state_conn, table_key, latest_wm, next_seq,
                    rows_processed, files_written, duration_so_far,
                )
                next_seq += 1

        finally:
            src_conn.close()

        if files_written == 0:
            log.info("  Nothing to do — already up to date.")
            state.save_skipped(state_conn, table_key)
        else:
            elapsed = int(time.perf_counter() - run_start)
            log.info(
                f"  ✓ {rows_processed:,} rows, {files_written} file(s) "
                f"in {elapsed}s.  "
                f"New watermark: {latest_wm.isoformat() if latest_wm else 'N/A'}"
            )

    except Exception as ex:
        log.exception(f"  ✗ Error processing {table_key}: {ex}")
        state.save_error(state_conn, table_key, str(ex))

    finally:
        state_conn.close()

    log.info(f"└── {table_key} done")
