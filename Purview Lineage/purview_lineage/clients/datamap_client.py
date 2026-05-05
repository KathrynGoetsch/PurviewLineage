"""
Microsoft Purview Data Map API implementation.

This is the newer surface (api-version 2023-09-01 and later) that
Microsoft is steering everyone toward. The shape is mostly compatible
with Atlas but the base path and a few payload fields differ.

Endpoint reference:
    Base: https://{account_name}.purview.azure.com/datamap/api

Notes on what's the same vs different:
- /entity, /entity/bulk, /types/typedefs, /search/query - same shapes.
- Auth and resource scope are identical (https://purview.azure.net).
- api-version query parameter is REQUIRED.
- Some response envelopes differ slightly (eg `value` wrapping in
  searches). We normalize to Atlas-shape for callers.

For our needs the two surfaces are functionally interchangeable; this
client exists so that when MS deprecates the Atlas surface (which they
will, eventually) we just switch the factory's default and move on.
"""
from __future__ import annotations

import json
import logging
import time
from typing import Any

import requests

from ..auth.credential import PurviewCredential
from ..models import AssetRef, LineageEdge
from .atlas_client import AtlasPurviewClient
from .base import PurviewClient

log = logging.getLogger(__name__)


class DataMapPurviewClient(AtlasPurviewClient):
    """Inherits the Atlas client and overrides only the base URL + api-version.

    Almost all of the actual logic (payload shaping, retries, idempotency)
    is identical, which is why this is a small subclass rather than a
    parallel implementation. If MS diverges the surfaces further this is
    the place to override.
    """

    API_VERSION = "2023-09-01"

    def __init__(self, account_name: str, credential: PurviewCredential, timeout: int = 60):
        super().__init__(account_name=account_name, credential=credential, timeout=timeout)
        self.base = f"https://{account_name}.purview.azure.com/datamap/api"

    def _request(self, method: str, path: str, **kwargs) -> requests.Response:
        # Inject api-version on every call.
        params = kwargs.pop("params", None) or {}
        params.setdefault("api-version", self.API_VERSION)
        kwargs["params"] = params
        return super()._request(method, path, **kwargs)
