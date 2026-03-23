"""
onelake/landing_zone.py
───────────────────────
Manages Landing Zone folder-level operations on OneLake.

Responsibilities
────────────────
- Write _metadata.json (declares PK columns for UPSERT routing) — once only
- Purge the Landing Zone folder for a table during a reseed

NOTE: Parquet file upload is no longer handled here.
DuckDB's Azure extension in parquet_writer.py writes directly to OneLake
via abfss://, so the ADLS SDK is only needed for the two folder-level
operations above.
"""

import json
import logging

import config
from azure.identity import ClientSecretCredential
from azure.storage.filedatalake import DataLakeServiceClient

log = logging.getLogger(__name__)


def _build_adls_client() -> DataLakeServiceClient:
    """
    Builds an authenticated ADLS client using the Service Principal
    credentials retrieved from Key Vault.
    """
    cred = ClientSecretCredential(
        tenant_id=config.fabric_tenant_id(),
        client_id=config.fabric_client_id(),
        client_secret=config.fabric_client_secret(),
    )
    return DataLakeServiceClient(account_url=config.ONELAKE_URL, credential=cred)


def _lz_dir(table_folder: str) -> str:
    """Full directory path within the workspace filesystem for a table."""
    return (
        f"{config.fabric_mirrored_db_id()}"
        f"/Files/LandingZone/{table_folder}"
    )


def ensure_metadata_json(table_folder: str, pk_list: list[str]) -> None:
    """
    Write _metadata.json for the table if it does not already exist.

    Tells Open Mirroring which column(s) to use as the primary key when
    routing UPSERT operations to the correct Delta row.  keyColumns is
    immutable once written — we check for existence and never overwrite.
    After a reseed (folder deleted) this recreates the file cleanly,
    picking up any PK change made in MetadataOpenMirroring.
    """
    client = _build_adls_client()
    fs     = client.get_file_system_client(config.fabric_workspace_id())
    path   = f"{_lz_dir(table_folder)}/_metadata.json"
    fc     = fs.get_file_client(path)

    try:
        fc.get_file_properties()
        log.info(f"  _metadata.json already exists for {table_folder} — skipping.")
        return
    except Exception:
        pass

    payload = json.dumps(
        {"keyColumns": pk_list, "FileExtension": ".parquet"}, indent=2
    ).encode()
    fc.create_file()
    fc.append_data(payload, offset=0, length=len(payload))
    fc.flush_data(len(payload))
    log.info(f"  Created _metadata.json for {table_folder}  keyColumns={pk_list}")


def purge_folder(table_folder: str) -> None:
    """
    Deletes the entire Landing Zone folder for a table.

    Used during a schema-drift reseed or a full daily reload (LoadType='Full').
    After deletion, Open Mirroring treats the next upload as a brand-new table
    with no prior Delta history.  A missing folder is silently ignored.
    """
    client = _build_adls_client()
    fs     = client.get_file_system_client(config.fabric_workspace_id())
    path   = _lz_dir(table_folder)
    try:
        fs.get_directory_client(path).delete_directory()
        log.info(f"  [RESEED] Deleted Landing Zone folder: {path}")
    except Exception as ex:
        log.warning(f"  [RESEED] Folder may not exist yet (safe to ignore): {ex}")
