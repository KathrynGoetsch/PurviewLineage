"""
Atlas REST API implementation.

This is the classic /catalog/api/atlas/v2 surface that the Microsoft
TechNet UK articles use, and what PyApacheAtlas wraps. We talk to it
directly with `requests` so we don't pull in PyApacheAtlas as a hard
dependency (and so this code keeps working as PyApacheAtlas falls
behind newer Purview features).

Endpoint reference:
    Base: https://{account_name}.purview.azure.com/catalog/api/atlas/v2

Common operations:
    GET    /entity/uniqueAttribute/type/{typeName}?attr:qualifiedName=...
    POST   /entity/bulk
    POST   /types/typedefs
    GET    /search/query  (POST in newer versions)

Retry behavior: the client retries on 429 (with `Retry-After`) and on
5xx with exponential backoff up to 5 attempts. Beyond that it raises -
the orchestrator decides whether to fail the run or skip the edge.
"""
from __future__ import annotations

import json
import logging
import time
from typing import Any

import requests

from ..auth.credential import PurviewCredential
from ..models import AssetRef, LineageEdge
from .base import PurviewClient

log = logging.getLogger(__name__)


class AtlasPurviewClient(PurviewClient):
    def __init__(self, account_name: str, credential: PurviewCredential, timeout: int = 60):
        self.account_name = account_name
        self.credential = credential
        self.timeout = timeout
        self.base = f"https://{account_name}.purview.azure.com/catalog/api/atlas/v2"
        self._session = requests.Session()

    # ------------------------------------------------------------------ low-level

    def _headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self.credential.get_token()}",
            "Content-Type": "application/json",
        }

    def _request(self, method: str, path: str, **kwargs) -> requests.Response:
        url = f"{self.base}{path}"
        max_attempts = 5
        for attempt in range(1, max_attempts + 1):
            resp = self._session.request(
                method, url, headers=self._headers(), timeout=self.timeout, **kwargs
            )
            if resp.status_code == 429:
                wait = int(resp.headers.get("Retry-After", 2 ** attempt))
                log.warning("429 from Purview, sleeping %ss (attempt %s/%s)", wait, attempt, max_attempts)
                time.sleep(wait)
                continue
            if 500 <= resp.status_code < 600 and attempt < max_attempts:
                wait = 2 ** attempt
                log.warning("%s from Purview, retrying in %ss", resp.status_code, wait)
                time.sleep(wait)
                continue
            return resp
        return resp  # last response, with whatever status

    # ------------------------------------------------------------------ entity ops

    def get_entity(self, qualified_name: str, type_name: str) -> dict | None:
        resp = self._request(
            "GET",
            f"/entity/uniqueAttribute/type/{type_name}",
            params={"attr:qualifiedName": qualified_name},
        )
        if resp.status_code == 404:
            return None
        resp.raise_for_status()
        return resp.json()

    def find_by_qualified_name(self, qualified_name: str) -> AssetRef | None:
        # Search across all types - useful when caller doesn't know the type.
        body = {"keywords": qualified_name, "limit": 5, "filter": {"qualifiedName": qualified_name}}
        resp = self._request("POST", "/search/advanced", data=json.dumps(body))
        if resp.status_code == 404:
            return None
        resp.raise_for_status()
        hits = resp.json().get("value", [])
        for h in hits:
            if h.get("qualifiedName") == qualified_name:
                return AssetRef(
                    qualified_name=qualified_name,
                    type_name=h.get("entityType", "DataSet"),
                    name=h.get("name"),
                )
        return None

    def upsert_entities(self, entities: list[dict]) -> dict:
        body = {"entities": entities}
        resp = self._request("POST", "/entity/bulk", data=json.dumps(body))
        resp.raise_for_status()
        return resp.json()

    def upsert_lineage_edge(self, edge: LineageEdge) -> dict:
        """Build the Atlas payload for one edge and POST /entity/bulk.

        Mirrors the pattern from the MS TechNet article: each input/output
        gets a placeholder entity (so the relationship exists even if the
        asset hasn't been scanned), and a process entity binds them. We
        rely on Atlas's behavior that posting an entity with an existing
        qualifiedName will *update* rather than create a duplicate.

        IMPORTANT (per article): if `edge.process_qualified_name()`
        collides with an existing process, that existing process's
        lineage will be replaced. Our `process_qualified_name` includes
        source_run_id specifically to avoid that.
        """
        # Use negative GUIDs for transient inputs/outputs - Atlas semantics
        # for "create if missing, otherwise resolve by qualifiedName".
        guid_seq = iter(range(-1, -10_000, -1))

        def _entity_payload(asset: AssetRef) -> dict:
            return {
                "guid": str(next(guid_seq)),
                "typeName": asset.type_name,
                "attributes": {
                    "qualifiedName": asset.qualified_name,
                    "name": asset.display_name(),
                },
                "status": "ACTIVE",
            }

        input_entities = [_entity_payload(a) for a in edge.inputs]
        output_entities = [_entity_payload(a) for a in edge.outputs]

        process_entity = {
            "guid": str(next(guid_seq)),
            "typeName": edge.process_type,
            "attributes": {
                "qualifiedName": edge.process_qualified_name(),
                "name": edge.process_name,
                "inputs": [{"guid": e["guid"], "typeName": e["typeName"]} for e in input_entities],
                "outputs": [{"guid": e["guid"], "typeName": e["typeName"]} for e in output_entities],
                **edge.attributes,
            },
            "status": "ACTIVE",
        }
        if edge.column_mapping:
            process_entity["attributes"]["columnMapping"] = json.dumps(edge.column_mapping)

        return self.upsert_entities([*input_entities, *output_entities, process_entity])

    # ------------------------------------------------------------------ typedefs

    def upload_typedef(self, typedef: dict) -> dict:
        resp = self._request(
            "POST",
            "/types/typedefs",
            data=json.dumps(typedef),
            params={"force_update": "true"},
        )
        if resp.status_code == 409:  # already exists - try PUT (update)
            resp = self._request("PUT", "/types/typedefs", data=json.dumps(typedef))
        resp.raise_for_status()
        return resp.json()
