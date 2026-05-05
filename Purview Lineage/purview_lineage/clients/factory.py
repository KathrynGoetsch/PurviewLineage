"""
Client factory.

One place that knows how to assemble a `PurviewClient` from settings.
Callers don't need to import the concrete classes.
"""
from __future__ import annotations

import logging

from ..auth import (
    ManagedIdentityPurviewCredential,
    PurviewCredential,
    ServicePrincipalPurviewCredential,
)
from ..settings import Settings
from .atlas_client import AtlasPurviewClient
from .base import PurviewClient
from .datamap_client import DataMapPurviewClient

log = logging.getLogger(__name__)


def _build_credential(settings: Settings) -> PurviewCredential:
    if settings.auth_method == "managed_identity":
        return ManagedIdentityPurviewCredential(client_id=settings.managed_identity_client_id)
    if settings.auth_method == "service_principal":
        return ServicePrincipalPurviewCredential(
            client_id=settings.sp_client_id,
            client_secret=settings.sp_client_secret,
            tenant_id=settings.sp_tenant_id,
        )
    raise ValueError(f"Unknown auth_method: {settings.auth_method}")


def build_client(settings: Settings) -> PurviewClient:
    cred = _build_credential(settings)
    if settings.api_flavor == "atlas":
        return AtlasPurviewClient(account_name=settings.purview_account, credential=cred)
    if settings.api_flavor == "datamap":
        return DataMapPurviewClient(account_name=settings.purview_account, credential=cred)
    raise ValueError(f"Unknown api_flavor: {settings.api_flavor}")
