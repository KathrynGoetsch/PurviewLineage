"""
Managed Identity (and SP) credential providers built on azure-identity.

Why two of them: most Databricks Jobs clusters use a system or
user-assigned managed identity, but local development and CI typically
use a service principal. Both are wired through the same
`PurviewCredential` interface so the rest of the package doesn't care.

Cluster prerequisites (managed identity case):
- The cluster instance pool / single-user cluster has a system or
  user-assigned managed identity attached.
- That identity has been granted at least Purview "Data Curator" on the
  collection(s) you intend to write to.

Token caching: azure-identity caches and refreshes for us.
"""
from __future__ import annotations

import logging
import os
from typing import Optional

from .credential import PurviewCredential, PURVIEW_SCOPE

log = logging.getLogger(__name__)


class ManagedIdentityPurviewCredential(PurviewCredential):
    """Use the Databricks cluster's managed identity.

    Pass `client_id` for a user-assigned identity; omit for the system
    identity. The DefaultAzureCredential fallback is intentionally NOT
    used here - we want a hard failure if MI isn't configured rather than
    silently falling back to az cli credentials in prod.
    """

    def __init__(self, client_id: Optional[str] = None):
        # Imported lazily so the package imports cleanly outside Databricks
        # (eg in unit tests) when azure-identity isn't installed.
        from azure.identity import ManagedIdentityCredential

        self._cred = ManagedIdentityCredential(client_id=client_id) if client_id else ManagedIdentityCredential()

    def get_token(self) -> str:
        token = self._cred.get_token(PURVIEW_SCOPE)
        return token.token


class ServicePrincipalPurviewCredential(PurviewCredential):
    """Service Principal auth via client_id / client_secret / tenant_id.

    Reads from the constructor args, then falls back to env vars
    (AZURE_CLIENT_ID / AZURE_CLIENT_SECRET / AZURE_TENANT_ID) so this can
    be driven by Databricks secret scope -> spark conf -> env var.
    """

    def __init__(
        self,
        client_id: Optional[str] = None,
        client_secret: Optional[str] = None,
        tenant_id: Optional[str] = None,
    ):
        from azure.identity import ClientSecretCredential

        client_id = client_id or os.environ.get("AZURE_CLIENT_ID")
        client_secret = client_secret or os.environ.get("AZURE_CLIENT_SECRET")
        tenant_id = tenant_id or os.environ.get("AZURE_TENANT_ID")

        missing = [
            n for n, v in [("client_id", client_id), ("client_secret", client_secret), ("tenant_id", tenant_id)]
            if not v
        ]
        if missing:
            raise ValueError(f"ServicePrincipalPurviewCredential missing: {missing}")

        self._cred = ClientSecretCredential(
            tenant_id=tenant_id, client_id=client_id, client_secret=client_secret
        )

    def get_token(self) -> str:
        token = self._cred.get_token(PURVIEW_SCOPE)
        return token.token
