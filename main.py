"""
main.py
───────
Entry point for the daily Fabric mirror run.

Concurrency model
─────────────────
Tables are mirrored in parallel using a ThreadPoolExecutor capped at
MAX_CONCURRENT_TABLES (default 40, set in config.py).

Each worker thread calls pipeline.run_table(), which opens its own SQL Server,
Fabric SQL, and DuckDB connections — there is no shared mutable state.
DuckDB writes Parquet directly to OneLake via abfss://, so no shared ADLS
client or local staging directory is needed.

With 150 tables and 40 workers the scheduler fills the pool immediately and
processes tables in waves as workers complete, so at steady state roughly 40
tables are in flight at any moment.
"""

import logging
import logging.handlers
from pathlib import Path
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
import config
from db import state_store as state
from pipeline import run_table


def setup_logging() -> None:
    Path(config.LOG_PATH).parent.mkdir(parents=True, exist_ok=True)
    fmt  = logging.Formatter(
        "%(asctime)s  %(levelname)-8s  %(name)s  %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    fh = logging.handlers.RotatingFileHandler(
        config.LOG_PATH, maxBytes=10 * 1024 * 1024, backupCount=5, encoding="utf-8"
    )
    fh.setFormatter(fmt)
    root.addHandler(fh)
    ch = logging.StreamHandler()
    ch.setFormatter(fmt)
    root.addHandler(ch)


def main() -> None:
    log = logging.getLogger(__name__)

    state_conn = state.open_state_conn()      # used only to read the table list

    try:
        tables = state.load_active_tables(state_conn)
    finally:
        state_conn.close()                    # close immediately; workers open their own

    if not tables:
        log.info("No active tables found in MetadataOpenMirroring — nothing to do.")
        return

    log.info(
        f"Found {len(tables)} active table(s).  "
        f"Running up to {config.MAX_CONCURRENT_TABLES} concurrently."
    )

    completed = 0
    errors    = 0

    with ThreadPoolExecutor(
        max_workers=config.MAX_CONCURRENT_TABLES,
        thread_name_prefix="mirror",
    ) as pool:
        # Submit all tables upfront; the pool queues any beyond MAX_CONCURRENT_TABLES
        futures = {
            pool.submit(run_table, table_def): table_def["table_key"]
            for table_def in tables
        }

        for future in as_completed(futures):
            table_key = futures[future]
            completed += 1
            try:
                future.result()   # re-raises any unhandled exception from the thread
            except Exception as ex:
                errors += 1
                log.error(f"  Thread failed for {table_key}: {ex}")

            log.info(f"  Progress: {completed}/{len(tables)} tables done  ({errors} error(s))")

    log.info(
        f"All tables processed.  "
        f"{completed - errors} succeeded, {errors} failed."
    )


if __name__ == "__main__":
    setup_logging()
    log = logging.getLogger(__name__)
    log.info("═" * 60)
    log.info("Fabric Mirror — daily run started")
    start = time.perf_counter()
    try:
        main()
    except Exception:
        log.exception("Fatal unhandled error.")
        raise
    finally:
        log.info(f"Total elapsed: {time.perf_counter() - start:.1f}s")
        log.info("═" * 60)
