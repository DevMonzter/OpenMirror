"""
config.py
─────────
Infrastructure-level settings for the mirror process.

Fabric credentials (Service Principal) are loaded lazily from Azure Key Vault.
SQL Server connections use Windows Integrated Security throughout — no
credentials are stored for SQL Server.

Port 1433 workaround
────────────────────
If port 1433 is blocked between the gateway machine and SQL Server, set
SQL_PORT to the port SQL Server is actually listening on, or use Named Pipes:

    Named Pipes:  set SQL_SERVER = r"np:\\MYSERVER\pipe\sql\query"
                  and set SQL_PORT = None

    Non-standard port:  set SQL_PORT = 1434 (or whatever your DBA configured)

The gateway machine already opens outbound HTTPS (:443) to reach the Power BI
relay — OneLake writes go through that same path.
"""

import os
import logging
from functools import lru_cache

log = logging.getLogger(__name__)

# ── SQL Server (on-prem, Windows Integrated Security) ─────────────────────────
# Both the source databases AND the abc_ext state store live on this instance.
SQL_SERVER  = os.getenv("SQL_SERVER", r"MYSERVER\SQLINSTANCE")
SQL_PORT    = os.getenv("SQL_PORT", None)    # None = use default (1433)
                                              # Set to override, e.g. "1434"
SQL_DRIVER  = "{ODBC Driver 18 for SQL Server}"

# ── State store (abc_ext on the same SQL Server instance) ─────────────────────
STATE_DATABASE = "abc_ext"
STATE_SCHEMA   = "dbo"
STATE_TABLE    = "MetadataOpenMirroring"

# ── Fabric / OneLake ──────────────────────────────────────────────────────────
ONELAKE_URL  = "https://onelake.dfs.fabric.microsoft.com"
ONELAKE_DFS  = "onelake.dfs.fabric.microsoft.com"

# ── Key Vault (for Fabric Service Principal credentials only) ─────────────────
# Secret names in the vault:
#   fabric-tenant-id, fabric-client-id, fabric-client-secret,
#   fabric-workspace-id, fabric-mirrored-db-id
KEY_VAULT_URL        = os.getenv("KEY_VAULT_URL", "https://your-vault.vault.azure.net/")
USE_MANAGED_IDENTITY = os.getenv("USE_MANAGED_IDENTITY", "false").lower() == "true"

# ── Concurrency ───────────────────────────────────────────────────────────────
MAX_CONCURRENT_TABLES = int(os.getenv("MAX_CONCURRENT_TABLES", "40"))

# ── Tuning ────────────────────────────────────────────────────────────────────
BATCH_SIZE          = 500_000
PARQUET_COMPRESSION = "snappy"

# ── Full-load gap warning ─────────────────────────────────────────────────────
FULL_LOAD_GAP_WARN_SECONDS = int(os.getenv("FULL_LOAD_GAP_WARN_SECONDS", "30"))

# ── Local paths ───────────────────────────────────────────────────────────────
LOG_PATH = r"C:\mirror\logs\mirror_fabric.log"


# ── SQL Server connection string builder ──────────────────────────────────────

def sql_conn_str(database: str) -> str:
    """
    Builds a Windows Integrated Security connection string.
    Applies SQL_PORT if set; otherwise lets the driver use the default.
    """
    server = f"{SQL_SERVER},{SQL_PORT}" if SQL_PORT else SQL_SERVER
    return (
        f"DRIVER={SQL_DRIVER};"
        f"SERVER={server};"
        f"DATABASE={database};"
        "Trusted_Connection=yes;"
        "Encrypt=yes;TrustServerCertificate=yes;"
    )


# ── Key Vault secret loader ───────────────────────────────────────────────────

@lru_cache(maxsize=None)
def _kv_client():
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
    """Fetches a secret from Key Vault, cached for the process lifetime."""
    log.debug(f"Loading secret '{name}' from Key Vault …")
    return _kv_client().get_secret(name).value


# ── Fabric credential accessors ───────────────────────────────────────────────

def fabric_tenant_id()      -> str: return secret("fabric-tenant-id")
def fabric_client_id()      -> str: return secret("fabric-client-id")
def fabric_client_secret()  -> str: return secret("fabric-client-secret")
def fabric_workspace_id()   -> str: return secret("fabric-workspace-id")
def fabric_mirrored_db_id() -> str: return secret("fabric-mirrored-db-id")
