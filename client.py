"""
onelake/client.py
─────────────────
Builds the authenticated Azure Data Lake Storage client used to talk to OneLake.

OneLake exposes the ADLS Gen2 DFS API, so the standard
azure-storage-file-datalake SDK works correctly.  Authentication is via a
Service Principal (ClientSecretCredential) — credentials are pulled from config.
"""

import config
from azure.identity import ClientSecretCredential
from azure.storage.filedatalake import DataLakeServiceClient


def build_client() -> DataLakeServiceClient:
    """
    Returns a DataLakeServiceClient authenticated against the OneLake endpoint.
    The Service Principal must have Fabric Workspace Member (or Contributor) role.
    """
    credential = ClientSecretCredential(
        tenant_id=config.FABRIC_TENANT_ID,
        client_id=config.FABRIC_CLIENT_ID,
        client_secret=config.FABRIC_CLIENT_SECRET,
    )
    return DataLakeServiceClient(
        account_url=config.ONELAKE_URL,
        credential=credential,
    )
