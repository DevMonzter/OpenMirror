"""
pipeline.py
───────────
Orchestrates the end-to-end replication of a single table.

Control flow
────────────
    0.  Fetch schema from sys.columns → compute fingerprint
            If fingerprint differs from stored value:
              → log WARNING, trigger reseed, update stored fingerprint
              → the reseed block below handles the rest automatically

    1.  LoadType = 'Full'   →  auto-reseed on every run
            ⚠ Gap warning if previous run exceeded FULL_LOAD_GAP_WARN_SECONDS

    2.  NeedsReseed = 1     →  operator-triggered or auto-triggered reseed
            Purges Landing Zone folder, resets WatermarkValue + FileSeq

    3.  WatermarkValue NULL →  full load via PK-range chunking
    4.  WatermarkValue set  →  incremental OFFSET/FETCH on changed rows

Data flow
─────────
    SQL Server  ──pyodbc──►  PyArrow Table (explicit schema)
                             ──DuckDB Azure──►  OneLake Landing Zone (abfss://)

No local staging files are created.  DuckDB writes directly to OneLake.
"""

import logging
import time
from datetime import datetime
from pathlib import Path

import config
from db import source as src
from db import state_store as state
from onelake import landing_zone as lz
from onelake import parquet_writer as pw

log = logging.getLogger(__name__)


def run_table(table_def: dict) -> None:
    """
    Mirrors a single table end-to-end.  Thread-safe — opens its own
    state-store and source connections; no shared mutable state.

    table_def keys (snake_case mapped from MetadataOpenMirroring):
        table_key                "abc.dbo.SalesFact"
        source_database          "abc"
        source_schema            "dbo"
        source_table             "SalesFact"
        primary_key              "SalesKey"
        watermark_col            "_LastUpdatetime" | None
        load_type                'Full' | 'Incremental'
        full_load_chunks         20 | None
        schema_fingerprint       "<hex>" | None
        watermark_value          datetime | None
        file_seq                 int
        needs_reseed             bool
        last_run_duration_seconds int | None
    """
    table_key         = table_def["table_key"]
    source_database   = table_def["source_database"]
    source_schema     = table_def["source_schema"]
    source_table      = table_def["source_table"]
    primary_key       = table_def["primary_key"]
    pk_list           = [k.strip() for k in primary_key.split(",")]
    watermark_col     = table_def["watermark_col"]          # may be None
    load_type         = table_def["load_type"]
    full_load_chunks  = table_def["full_load_chunks"]
    stored_fp         = table_def["schema_fingerprint"]     # may be None
    last_wm           = table_def["watermark_value"]
    next_seq          = (table_def["file_seq"] or 0) + 1
    needs_reseed      = bool(table_def["needs_reseed"])
    prev_duration     = table_def["last_run_duration_seconds"]
    table_folder      = table_key

    run_start  = time.perf_counter()
    state_conn = state.open_state_conn()
    src_conn   = src.open_source_conn(source_database)

    log.info(
        f"┌── {table_key}  "
        f"[{source_database}].[{source_schema}].[{source_table}]  "
        f"load_type={load_type}  reseed={needs_reseed}"
    )

    try:
        # ── 0. Schema fetch + fingerprint check ───────────────────────────────
        pa_schema, live_fp = src.fetch_schema_and_fingerprint(
            src_conn, source_schema, source_table
        )
        log.info(f"  Schema: {len(pa_schema)} columns  fingerprint={live_fp[:12]}…")

        if stored_fp is None:
            # First ever run — store the fingerprint, no reseed needed
            log.info("  SchemaFingerprint not yet set — recording baseline.")
            state.save_schema_fingerprint(state_conn, table_key, live_fp)
            stored_fp = live_fp

        elif live_fp != stored_fp:
            # Schema has drifted since the last run
            log.warning(
                f"  [SCHEMA DRIFT] Fingerprint changed for {table_key}  "
                f"stored={stored_fp[:12]}…  live={live_fp[:12]}…  "
                "Triggering automatic reseed."
            )
            state.save_schema_fingerprint(state_conn, table_key, live_fp)
            needs_reseed = True

        # ── 1. Full daily reload: auto-trigger reseed ─────────────────────────
        if load_type == 'Full':
            if prev_duration and prev_duration > config.FULL_LOAD_GAP_WARN_SECONDS:
                log.warning(
                    f"  [GAP WARNING] {table_key} has LoadType='Full' but the "
                    f"previous run took {prev_duration}s, exceeding the "
                    f"{config.FULL_LOAD_GAP_WARN_SECONDS}s tolerance.  "
                    "Consider switching LoadType to 'Incremental'."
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

        # ── 3. Write _metadata.json ───────────────────────────────────────────
        lz.ensure_metadata_json(table_folder, pk_list)

        # ── 4. Extract and write directly to OneLake via DuckDB ──────────────
        is_initial_load = (last_wm is None)
        log.info(
            f"  Mode: {'FULL LOAD' if is_initial_load else 'INCREMENTAL'}"
            + ("" if is_initial_load
               else f"  [{watermark_col}] > {last_wm.isoformat()}")
        )

        files_written  = 0
        rows_processed = 0
        latest_wm: datetime | None = last_wm

        for arrow_batch, batch_wm in src.extract_batches(
            conn=src_conn,
            source_schema=source_schema,
            source_table=source_table,
            primary_key=primary_key,
            watermark_col=watermark_col,
            last_watermark=last_wm,
            batch_size=config.BATCH_SIZE,
            full_load_chunks=full_load_chunks,
            schema=pa_schema,
        ):
            # Incremental → add UPSERT marker; full load → omit it
            if not is_initial_load:
                arrow_batch = pw.add_upsert_marker(arrow_batch)

            # Direct write to OneLake — no local file created
            pw.write(arrow_batch, table_folder, next_seq)

            rows_processed += len(arrow_batch)
            files_written  += 1
            if batch_wm is not None:
                latest_wm = batch_wm
            duration_so_far = int(time.perf_counter() - run_start)

            # Commit progress after every successful remote write
            state.save_batch_success(
                state_conn, table_key, latest_wm, next_seq,
                rows_processed, files_written, duration_so_far,
            )
            next_seq += 1

        if files_written == 0:
            log.info("  Nothing to do — already up to date.")
            state.save_skipped(state_conn, table_key)
        else:
            elapsed = int(time.perf_counter() - run_start)
            log.info(
                f"  ✓ {rows_processed:,} rows, {files_written} file(s) "
                f"in {elapsed}s.  "
                f"Watermark: {latest_wm.isoformat() if latest_wm else 'N/A'}"
            )

    except Exception as ex:
        log.exception(f"  ✗ Error processing {table_key}: {ex}")
        state.save_error(state_conn, table_key, str(ex))

    finally:
        src_conn.close()
        state_conn.close()

    log.info(f"└── {table_key} done")
