"""
config.py
─────────
Infrastructure-level settings for the mirror process.

Credentials are loaded lazily from Azure Key Vault on first access.
Non-secret settings (server names, tuning parameters) are read from
environment variables with sensible defaults.

Key Vault secret name convention (configure these in your vault):
    fabric-tenant-id
    fabric-client-id
    fabric-client-secret
    fabric-workspace-id
    fabric-mirrored-db-id
    fabric-sql-endpoint

The managed identity or Service Principal used to RUN this script must have
the Key Vault Secrets User role on the vault.  If the gateway machine has a
System-Assigned Managed Identity, set USE_MANAGED_IDENTITY = True and no
client credentials are needed to authenticate to Key Vault itself.
"""

import os
import logging
from functools import lru_cache

log = logging.getLogger(__name__)

# ── Key Vault ─────────────────────────────────────────────────────────────────
KEY_VAULT_URL         = os.getenv("KEY_VAULT_URL", "https://your-vault.vault.azure.net/")
USE_MANAGED_IDENTITY  = os.getenv("USE_MANAGED_IDENTITY", "false").lower() == "true"

# ── On-prem SQL Server (source databases) ─────────────────────────────────────
SQL_SERVER  = os.getenv("SQL_SERVER", r"MYSERVER\SQLINSTANCE")
SQL_DRIVER  = "{ODBC Driver 18 for SQL Server}"

# ── State store location ──────────────────────────────────────────────────────
STATE_DATABASE = "MetaData"
STATE_SCHEMA   = "dbo"
STATE_TABLE    = "MetadataOpenMirroring"

ONELAKE_URL    = "https://onelake.dfs.fabric.microsoft.com"
ONELAKE_DFS    = "onelake.dfs.fabric.microsoft.com"   # used in abfss:// URIs

# ── Concurrency ───────────────────────────────────────────────────────────────
MAX_CONCURRENT_TABLES = int(os.getenv("MAX_CONCURRENT_TABLES", "40"))

# ── Tuning ────────────────────────────────────────────────────────────────────
BATCH_SIZE          = 500_000
PARQUET_COMPRESSION = "snappy"   # snappy | gzip | zstd

# ── Full-load gap warning ─────────────────────────────────────────────────────
FULL_LOAD_GAP_WARN_SECONDS = int(os.getenv("FULL_LOAD_GAP_WARN_SECONDS", "30"))

# ── Local paths on the gateway machine ───────────────────────────────────────
LOG_PATH = r"C:\mirror\logs\mirror_fabric.log"


# ── Key Vault secret loader ───────────────────────────────────────────────────

@lru_cache(maxsize=None)
def _kv_client():
    """
    Returns an authenticated SecretClient for Key Vault.
    Uses ManagedIdentityCredential when USE_MANAGED_IDENTITY=true
    (recommended for the gateway machine if it has a system-assigned identity),
    otherwise falls back to DefaultAzureCredential which tries env vars,
    workload identity, and interactive auth in order.
    """
    from azure.keyvault.secrets import SecretClient
    if USE_MANAGED_IDENTITY:
        from azure.identity import ManagedIdentityCredential
        cred = ManagedIdentityCredential()
    else:
        from azure.identity import DefaultAzureCredential
        cred = DefaultAzureCredential()
    return SecretClient(vault_url=KEY_VAULT_URL, credential=cred)


@lru_cache(maxsize=None)
def secret(name: str) -> str:
    """
    Retrieves a secret from Key Vault by name and caches the result
    for the lifetime of the process (one cache-miss per secret per run).

    Secret names use hyphens as per Key Vault convention, e.g.:
        secret("fabric-client-id")
    """
    log.debug(f"Loading secret '{name}' from Key Vault …")
    return _kv_client().get_secret(name).value


# ── Convenience accessors (call these instead of os.getenv for secrets) ───────

def fabric_tenant_id()      -> str: return secret("fabric-tenant-id")
def fabric_client_id()      -> str: return secret("fabric-client-id")
def fabric_client_secret()  -> str: return secret("fabric-client-secret")
def fabric_workspace_id()   -> str: return secret("fabric-workspace-id")
def fabric_mirrored_db_id() -> str: return secret("fabric-mirrored-db-id")
def fabric_sql_endpoint()   -> str: return secret("fabric-sql-endpoint")
