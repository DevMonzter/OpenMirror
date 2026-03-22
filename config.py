"""
config.py
─────────
Infrastructure-level settings for the mirror process.

Table-level configuration (source database, schema, table name, primary key,
watermark column) lives entirely in dbo.MetadataOpenMirroring and is never
hardcoded here.

All sensitive values should be set as environment variables on the gateway
machine rather than edited directly in this file.
"""

import os

# ── On-prem SQL Server (source databases) ─────────────────────────────────────
# Uses Windows Integrated Security — no username or password.
# The Windows service account running the Scheduled Task must have:
#   db_datareader on every SourceDatabase listed in MetadataOpenMirroring
SQL_SERVER  = os.getenv("SQL_SERVER", r"MYSERVER\SQLINSTANCE")
SQL_DRIVER  = "{ODBC Driver 18 for SQL Server}"

# ── Fabric SQL state store (MetaData database) ────────────────────────────────
# The state-store table lives in a Fabric SQL database rather than on-prem.
# Fabric SQL endpoints use Entra ID (AAD) authentication — the same Service
# Principal used for OneLake is reused here, so no extra credential is needed.
#
# Find your endpoint in the Fabric portal:
#   Workspace  →  MetaData (SQL database)  →  Settings  →  SQL connection string
#   It looks like:  <guid>.datawarehouse.fabric.microsoft.com
FABRIC_SQL_ENDPOINT = os.getenv(
    "FABRIC_SQL_ENDPOINT",
    "your-workspace-guid.datawarehouse.fabric.microsoft.com"
)
STATE_DATABASE = "MetaData"
STATE_SCHEMA   = "dbo"
STATE_TABLE    = "MetadataOpenMirroring"

# ── Fabric / OneLake (Service Principal) ─────────────────────────────────────
# The SP needs Fabric Workspace Member role.
# It is also used to authenticate to the Fabric SQL endpoint above.
# OneLake uses Fabric RBAC — no separate ADLS RBAC assignment is required.
FABRIC_TENANT_ID      = os.getenv("FABRIC_TENANT_ID",      "your-tenant-id")
FABRIC_CLIENT_ID      = os.getenv("FABRIC_CLIENT_ID",      "your-sp-client-id")
FABRIC_CLIENT_SECRET  = os.getenv("FABRIC_CLIENT_SECRET",  "your-sp-client-secret")
FABRIC_WORKSPACE_ID   = os.getenv("FABRIC_WORKSPACE_ID",   "your-workspace-guid")
FABRIC_MIRRORED_DB_ID = os.getenv("FABRIC_MIRRORED_DB_ID", "your-mirrored-db-guid")

ONELAKE_URL = "https://onelake.dfs.fabric.microsoft.com"

# ── Tuning ────────────────────────────────────────────────────────────────────
# 500 000 rows/file is the empirical sweet spot from Open Mirroring benchmarks.
# See: https://www.rakirahman.me/fabric-open-mirorring-stress/
BATCH_SIZE          = 500_000
PARQUET_COMPRESSION = "snappy"   # snappy | gzip | zstd

# ── Local paths on the gateway machine ───────────────────────────────────────
LOG_PATH = r"C:\mirror\logs\mirror_fabric.log"
TMP_DIR  = r"C:\mirror\tmp"
