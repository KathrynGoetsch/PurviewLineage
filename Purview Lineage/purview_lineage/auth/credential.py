"""
Abstract credential interface.

Both Atlas and Data Map clients ask for `get_token()` -> str. Concrete
implementations decide where the token comes from (managed identity, SP,
device flow, etc).
"""
from __future__ import annotations

from abc import ABC, abstractmethod


# Purview's resource ID for Atlas-style and Data Map APIs alike.
PURVIEW_RESOURCE = "https://purview.azure.net"
PURVIEW_SCOPE = "https://purview.azure.net/.default"


class PurviewCredential(ABC):
    """Returns a bearer token for the Purview resource."""

    @abstractmethod
    def get_token(self) -> str:
        """Return a valid access_token string. Implementations should cache
        and refresh internally - callers will call this on every request."""
        ...
