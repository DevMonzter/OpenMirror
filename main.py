"""
main.py
───────
Entry point for the daily Fabric mirror run.

Responsibilities
────────────────
- Set up logging
- Open the state-store connection
- Build the OneLake ADLS client
- Load all active table definitions from mirror_state
- Delegate each table to pipeline.run_table()
- Report total elapsed time

This module contains no business logic — it is intentionally thin so that
the orchestration is easy to follow at a glance.
"""

import logging
import logging.handlers
import time
from pathlib import Path

import config
from db import state_store as state
from onelake.client import build_client
from pipeline import run_table


def setup_logging() -> None:
    Path(config.LOG_PATH).parent.mkdir(parents=True, exist_ok=True)
    fmt  = logging.Formatter(
        "%(asctime)s  %(levelname)-8s  %(name)s  %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    root = logging.getLogger()
    root.setLevel(logging.INFO)

    # Rotating file: 10 MB × 5 files (~50 MB max on disk)
    fh = logging.handlers.RotatingFileHandler(
        config.LOG_PATH, maxBytes=10 * 1024 * 1024, backupCount=5, encoding="utf-8"
    )
    fh.setFormatter(fmt)
    root.addHandler(fh)

    # Console output (visible when run interactively or via Scheduled Task stdout)
    ch = logging.StreamHandler()
    ch.setFormatter(fmt)
    root.addHandler(ch)


def main() -> None:
    log = logging.getLogger(__name__)
    log.info("═" * 60)
    log.info("Fabric Mirror — daily run started")

    tmp_dir = Path(config.TMP_DIR)
    tmp_dir.mkdir(parents=True, exist_ok=True)

    fs_client  = build_client()
    state_conn = state.open_state_conn()

    try:
        tables = state.load_active_tables(state_conn)

        if not tables:
            log.info("No active tables found in mirror_state — nothing to do.")
            return

        log.info(f"Found {len(tables)} active table(s).")

        for table_def in tables:
            run_table(
                table_def=table_def,
                state_conn=state_conn,
                fs_client=fs_client,
                tmp_dir=tmp_dir,
            )
    finally:
        state_conn.close()


if __name__ == "__main__":
    setup_logging()
    log = logging.getLogger(__name__)
    start = time.perf_counter()
    try:
        main()
    except Exception:
        log.exception("Fatal unhandled error.")
        raise
    finally:
        log.info(f"Total elapsed: {time.perf_counter() - start:.1f}s")
        log.info("═" * 60)
