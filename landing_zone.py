"""
onelake/landing_zone.py
───────────────────────
Manages the Open Mirroring Landing Zone on OneLake for a single table.

Responsibilities
────────────────
- Build the canonical Landing Zone folder path for a table
- Write _metadata.json once (declares primary key columns for UPSERT routing)
- Upload sequenced Parquet files (20-digit zero-padded filenames)
- Purge the entire folder during a schema-drift reseed

File naming contract (Open Mirroring requirement)
──────────────────────────────────────────────────
  00000000000000000001.parquet   ← first file ever uploaded for this table
  00000000000000000002.parquet   ← second file
  ...

Names must be 20-digit zero-padded integers, monotonically increasing across
ALL runs.  The file_seq column in mirror_state persists the last used sequence
number so continuity is maintained across process restarts.
"""

import json
import logging
from pathlib import Path

import config
from azure.storage.filedatalake import DataLakeServiceClient

log = logging.getLogger(__name__)


def _lz_dir(table_folder: str) -> str:
    """
    Full directory path within the workspace filesystem for a given table.
    table_folder is typically the table_key value, e.g. 'abc.dbo.SalesFact'.
    """
    return (
        f"{config.FABRIC_MIRRORED_DB_ID}"
        f"/Files/LandingZone/{table_folder}"
    )


def _file_client(fs_client: DataLakeServiceClient, path: str):
    fs = fs_client.get_file_system_client(config.FABRIC_WORKSPACE_ID)
    return fs.get_file_client(path)


def _dir_client(fs_client: DataLakeServiceClient, path: str):
    fs = fs_client.get_file_system_client(config.FABRIC_WORKSPACE_ID)
    return fs.get_directory_client(path)


def ensure_metadata_json(
    fs_client: DataLakeServiceClient,
    table_folder: str,
    pk_list: list[str],
) -> None:
    """
    Write _metadata.json for the table if it does not already exist.

    This file tells Open Mirroring which column(s) to use as the primary key
    when routing UPSERT operations to the correct Delta row.

    keyColumns is immutable once written — Open Mirroring will reject changes.
    We therefore check for existence first and never overwrite.
    After a reseed (folder was deleted) this will recreate the file cleanly,
    which also picks up any PK change you may have made in mirror_state.
    """
    path = f"{_lz_dir(table_folder)}/_metadata.json"
    fc   = _file_client(fs_client, path)

    try:
        fc.get_file_properties()
        log.info(f"  _metadata.json already exists for {table_folder} — skipping.")
        return
    except Exception:
        pass  # file not found → create it

    payload = json.dumps(
        {"keyColumns": pk_list, "FileExtension": ".parquet"}, indent=2
    ).encode()
    fc.create_file()
    fc.append_data(payload, offset=0, length=len(payload))
    fc.flush_data(len(payload))
    log.info(f"  Created _metadata.json for {table_folder}  keyColumns={pk_list}")


def upload_parquet(
    fs_client: DataLakeServiceClient,
    table_folder: str,
    file_seq: int,
    local_path: Path,
) -> None:
    """
    Uploads a single Parquet file to the Landing Zone.
    The remote filename is derived from file_seq — the caller (pipeline.py)
    is responsible for ensuring the sequence is monotonically increasing.
    """
    remote_name = f"{file_seq:020d}.parquet"
    remote_path = f"{_lz_dir(table_folder)}/{remote_name}"
    fc          = _file_client(fs_client, remote_path)
    data        = local_path.read_bytes()

    fc.create_file()
    fc.append_data(data, offset=0, length=len(data))
    fc.flush_data(len(data))

    log.info(
        f"  Uploaded {remote_name}  ({len(data) / 1_048_576:.2f} MB)"
    )


def purge_folder(fs_client: DataLakeServiceClient, table_folder: str) -> None:
    """
    Deletes the entire Landing Zone folder for a table.

    Used during a schema-drift reseed.  After deletion, Open Mirroring treats
    the next upload as a brand-new table with no prior Delta history.

    A missing folder is silently ignored — this is safe on a first-ever reseed
    before any data has been uploaded.
    """
    path = _lz_dir(table_folder)
    try:
        _dir_client(fs_client, path).delete_directory()
        log.info(f"  [RESEED] Deleted Landing Zone folder: {path}")
    except Exception as ex:
        log.warning(f"  [RESEED] Could not delete folder (may not exist yet): {ex}")
