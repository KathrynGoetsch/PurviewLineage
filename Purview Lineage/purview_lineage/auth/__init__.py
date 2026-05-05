"""Authentication providers for Purview clients."""
from .credential import PurviewCredential
from .managed_identity import ManagedIdentityPurviewCredential, ServicePrincipalPurviewCredential

__all__ = [
    "PurviewCredential",
    "ManagedIdentityPurviewCredential",
    "ServicePrincipalPurviewCredential",
]
