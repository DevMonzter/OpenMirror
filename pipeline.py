"""
pipeline.py
───────────
Orchestrates the end-to-end replication of a single table.

This module sits between main.py (which loops over all active tables) and the
individual db/ and onelake/ modules.  It owns the control flow for one table:

    1. Detect and handle a reseed request (schema drift)
    2. Ensure _metadata.json exists on the Landing Zone
    3. Open a source connection and extract batches
    4. Write each batch to a local Parquet file
    5. Upload the file to OneLake
    6. Commit progress to mirror_state after every successful upload
    7. Catch and record any error so one bad table never aborts the others
"""

import logging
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
    state_conn: pyodbc.Connection,
    fs_client: DataLakeServiceClient,
    tmp_dir: Path,
) -> None:
    """
    Mirrors a single table end-to-end.

    table_def keys (all sourced verbatim from mirror_state — nothing is derived):
        table_key       "abc.dbo.SalesFact"   unique identifier + LZ folder name
        source_database "abc"
        source_schema   "dbo"
        source_table    "SalesFact"
        primary_key     "SalesKey"            comma-separated for composite PKs
        watermark_col   "_LastUpdatetime"
        watermark_value          datetime | None  None triggers a full load
        initial_load_chunk_days  int | None       chunk window for full loads
        file_seq                 int              last successfully uploaded sequence
        needs_reseed             bool             True forces a full reload
    """
    table_key               = table_def["table_key"]
    source_database         = table_def["source_database"]
    source_schema           = table_def["source_schema"]
    source_table            = table_def["source_table"]
    pk_list                 = [k.strip() for k in table_def["primary_key"].split(",")]
    wm_col                  = table_def["watermark_col"]
    last_wm                 = table_def["watermark_value"]
    initial_load_chunk_days = table_def["initial_load_chunk_days"]
    next_seq                = (table_def["file_seq"] or 0) + 1
    needs_reseed            = bool(table_def["needs_reseed"])
    table_folder    = table_key   # Landing Zone folder mirrors the table_key

    log.info(
        f"┌── {table_key}  "
        f"[{source_database}].[{source_schema}].[{source_table}]  "
        f"reseed={needs_reseed}"
    )

    try:
        # ── 1. Schema-drift reseed ─────────────────────────────────────────────
        if needs_reseed:
            log.info("  [RESEED] Schema drift flagged — purging Landing Zone …")
            lz.purge_folder(fs_client, table_folder)
            state.reset_for_reseed(state_conn, table_key)
            last_wm  = None
            next_seq = 1
            log.info("  [RESEED] State reset — proceeding with full load.")

        # ── 2. Ensure _metadata.json ───────────────────────────────────────────
        lz.ensure_metadata_json(fs_client, table_folder, pk_list)

        # ── 3. Extract and upload ─────────────────────────────────────────────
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
                last_watermark=last_wm,
                batch_size=config.BATCH_SIZE,
                initial_load_chunk_days=initial_load_chunk_days,
            ):
                # ── 4. Add UPSERT marker (incremental only) ────────────────────
                if not is_initial_load:
                    arrow_batch = pw.add_upsert_marker(arrow_batch)

                # ── 5. Write to local staging file ────────────────────────────
                local_file = tmp_dir / f"{next_seq:020d}.parquet"
                pw.write(arrow_batch, local_file)

                # ── 6. Upload to OneLake ───────────────────────────────────────
                lz.upload_parquet(fs_client, table_folder, next_seq, local_file)

                rows_processed += len(arrow_batch)
                files_uploaded += 1
                latest_wm       = batch_max_wm

                # ── 7. Commit progress (per-batch, crash-safe) ─────────────────
                state.save_batch_success(
                    state_conn, table_key, latest_wm, next_seq,
                    rows_processed, files_uploaded,
                )
                next_seq += 1
                local_file.unlink(missing_ok=True)

        finally:
            src_conn.close()

        # ── Report outcome ─────────────────────────────────────────────────────
        if files_uploaded == 0:
            log.info("  Nothing to do — already up to date.")
            state.save_skipped(state_conn, table_key)
        else:
            log.info(
                f"  ✓ {rows_processed:,} rows, {files_uploaded} file(s).  "
                f"New watermark: "
                f"{latest_wm.isoformat() if latest_wm else 'N/A'}"
            )

    except Exception as ex:
        log.exception(f"  ✗ Error processing {table_key}: {ex}")
        state.save_error(state_conn, table_key, str(ex))

    log.info(f"└── {table_key} done")
