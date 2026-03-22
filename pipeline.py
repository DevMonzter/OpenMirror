"""
pipeline.py
───────────
Orchestrates the end-to-end replication of a single table.

Each call to run_table() is self-contained and opens its own database
connections, making it safe to execute concurrently in a thread pool.

Control flow
────────────
    1.  IsFullDailyLoad = 1  →  auto-trigger a reseed on every run
            ⚠  Gap warning: if the previous run took longer than
               FULL_RELOAD_GAP_WARN_SECONDS, log a WARNING before purging.
               The Delta table will be unavailable for the duration of the
               upload.  Only use this for small tables.

    2.  NeedsReseed = 1      →  operator-triggered reseed (schema drift)
            Purges the Landing Zone folder, resets state, proceeds with
            a full load.

    3.  WatermarkValue NULL  →  initial full load (first ever run, or post-reseed)
            Uses date-range chunking (InitialLoadChunkDays).

    4.  WatermarkValue set   →  incremental run
            Uses OFFSET/FETCH paging on changed rows only.
"""

import logging
import time
from datetime import datetime
from pathlib import Path

import pyodbc
from azure.storage.filedatalake import DataLakeServiceClient

import config
from db import source as src
from db import state_store as state
from onelake import landing_zone as lz
from onelake import parquet_writer as pw

log = logging.getLogger(__name__)


def run_table(
    table_def: dict,
    fs_client: DataLakeServiceClient,
    tmp_dir: Path,
) -> None:
    """
    Mirrors a single table end-to-end.

    Opens its own state-store connection so this function is thread-safe
    and can be called concurrently from a ThreadPoolExecutor in main.py.

    table_def keys (verbatim from MetadataOpenMirroring, snake_case mapped):
        table_key                "abc.dbo.SalesFact"
        source_database          "abc"
        source_schema            "dbo"
        source_table             "SalesFact"
        primary_key              "SalesKey"
        watermark_col            "_LastUpdatetime"
        null_watermark_sentinel  "1900-01-01"
        initial_load_chunk_days  30
        is_full_daily_load       False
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
    is_full_daily_load      = bool(table_def["is_full_daily_load"])
    last_wm                 = table_def["watermark_value"]
    next_seq                = (table_def["file_seq"] or 0) + 1
    needs_reseed            = bool(table_def["needs_reseed"])
    prev_duration           = table_def["last_run_duration_seconds"]
    table_folder            = table_key

    run_start = time.perf_counter()

    log.info(
        f"┌── {table_key}  "
        f"[{source_database}].[{source_schema}].[{source_table}]  "
        f"full_daily={is_full_daily_load}  reseed={needs_reseed}"
    )

    # Each thread opens its own state connection
    state_conn = state.open_state_conn()

    try:
        # ── 1. Full daily reload: auto-trigger reseed every run ───────────────
        if is_full_daily_load:
            if prev_duration and prev_duration > config.FULL_RELOAD_GAP_WARN_SECONDS:
                log.warning(
                    f"  [GAP WARNING] {table_key} is marked IsFullDailyLoad=1 but "
                    f"the previous run took {prev_duration}s, which exceeds the "
                    f"{config.FULL_RELOAD_GAP_WARN_SECONDS}s gap tolerance.  "
                    f"The Delta table will be unavailable for a similar duration.  "
                    f"Consider switching to watermark-based incremental replication."
                )
            needs_reseed = True   # fall through to the reseed block below

        # ── 2. Reseed: purge Landing Zone, reset state ────────────────────────
        if needs_reseed:
            log.info("  [RESEED] Purging Landing Zone …")
            lz.purge_folder(fs_client, table_folder)
            state.reset_for_reseed(state_conn, table_key)
            last_wm  = None
            next_seq = 1
            log.info("  [RESEED] State reset — proceeding with full load.")

        # ── 3. Write _metadata.json (once; recreated after reseed) ───────────
        lz.ensure_metadata_json(fs_client, table_folder, pk_list)

        # ── 4. Extract and upload ─────────────────────────────────────────────
        is_initial_load = (last_wm is None)
        log.info(
            f"  Mode: {'INITIAL FULL LOAD' if is_initial_load else 'INCREMENTAL'}"
            + ("" if is_initial_load else f"  [{wm_col}] > {last_wm.isoformat()}")
        )

        src_conn       = src.open_source_conn(source_database)
        files_uploaded = 0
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
                # Initial load  → no __rowMarker__ (Open Mirroring treats as INSERT)
                # Incremental   → __rowMarker__ = 4 (UPSERT keyed on pk_list)
                if not is_initial_load:
                    arrow_batch = pw.add_upsert_marker(arrow_batch)

                local_file = tmp_dir / f"{table_key.replace('.', '_')}_{next_seq:020d}.parquet"
                pw.write(arrow_batch, local_file)
                lz.upload_parquet(fs_client, table_folder, next_seq, local_file)

                rows_processed += len(arrow_batch)
                files_uploaded += 1
                latest_wm       = batch_max_wm
                duration_so_far = int(time.perf_counter() - run_start)

                state.save_batch_success(
                    state_conn, table_key, latest_wm, next_seq,
                    rows_processed, files_uploaded, duration_so_far,
                )
                next_seq += 1
                local_file.unlink(missing_ok=True)

        finally:
            src_conn.close()

        if files_uploaded == 0:
            log.info("  Nothing to do — already up to date.")
            state.save_skipped(state_conn, table_key)
        else:
            elapsed = int(time.perf_counter() - run_start)
            log.info(
                f"  ✓ {rows_processed:,} rows, {files_uploaded} file(s)  "
                f"in {elapsed}s.  "
                f"New watermark: {latest_wm.isoformat() if latest_wm else 'N/A'}"
            )

    except Exception as ex:
        log.exception(f"  ✗ Error processing {table_key}: {ex}")
        state.save_error(state_conn, table_key, str(ex))

    finally:
        state_conn.close()

    log.info(f"└── {table_key} done")
