"""
config.py
─────────
Infrastructure-level settings for the mirror process.

Table-level configuration lives entirely in dbo.MetadataOpenMirroring.
"""

import os

# ── On-prem SQL Server (source databases) ─────────────────────────────────────
SQL_SERVER  = os.getenv("SQL_SERVER", r"MYSERVER\SQLINSTANCE")
SQL_DRIVER  = "{ODBC Driver 18 for SQL Server}"

# ── Fabric SQL state store (MetaData database) ────────────────────────────────
# Find your endpoint in the Fabric portal:
#   Workspace → MetaData (SQL database) → Settings → SQL connection string
FABRIC_SQL_ENDPOINT = os.getenv(
    "FABRIC_SQL_ENDPOINT",
    "your-workspace-guid.datawarehouse.fabric.microsoft.com"
)
STATE_DATABASE = "MetaData"
STATE_SCHEMA   = "dbo"
STATE_TABLE    = "MetadataOpenMirroring"

# ── Fabric / OneLake (Service Principal) ─────────────────────────────────────
FABRIC_TENANT_ID      = os.getenv("FABRIC_TENANT_ID",      "your-tenant-id")
FABRIC_CLIENT_ID      = os.getenv("FABRIC_CLIENT_ID",      "your-sp-client-id")
FABRIC_CLIENT_SECRET  = os.getenv("FABRIC_CLIENT_SECRET",  "your-sp-client-secret")
FABRIC_WORKSPACE_ID   = os.getenv("FABRIC_WORKSPACE_ID",   "your-workspace-guid")
FABRIC_MIRRORED_DB_ID = os.getenv("FABRIC_MIRRORED_DB_ID", "your-mirrored-db-guid")

ONELAKE_URL = "https://onelake.dfs.fabric.microsoft.com"

# ── Concurrency ───────────────────────────────────────────────────────────────
# Number of tables to mirror in parallel.
# Each worker thread opens its own SQL Server and Fabric SQL connections, so
# this is bounded by your SQL Server's max connections and gateway machine RAM.
# 40 is a safe default for 150 tables on a modern gateway machine.
MAX_CONCURRENT_TABLES = int(os.getenv("MAX_CONCURRENT_TABLES", "40"))

# ── Tuning ────────────────────────────────────────────────────────────────────
BATCH_SIZE          = 500_000
PARQUET_COMPRESSION = "snappy"   # snappy | gzip | zstd

# ── Full daily reload gap warning ─────────────────────────────────────────────
# If a table with IsFullDailyLoad=1 completed its previous run in more than
# this many seconds, the script logs a WARNING before purging the folder.
# This flags tables whose reload time has grown past an acceptable gap window.
FULL_RELOAD_GAP_WARN_SECONDS = int(os.getenv("FULL_RELOAD_GAP_WARN_SECONDS", "30"))

# ── Local paths on the gateway machine ───────────────────────────────────────
LOG_PATH = r"C:\mirror\logs\mirror_fabric.log"
TMP_DIR  = r"C:\mirror\tmp"
