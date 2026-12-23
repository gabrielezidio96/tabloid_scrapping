"""Supabase PostgREST loading for transformed tabloid rows.

Uses plain ``httpx`` against the PostgREST endpoint instead of the ``supabase``
Python SDK, so the flow does not depend on an extra package being installed in
the worker and is not affected by the repository's ``supabase/`` migrations
directory shadowing the SDK's import name.

Supabase secret API keys (``sb_secret_...``) authenticate with the ``apikey``
header only; legacy JWT keys (``service_role``, ``eyJ...``) also need
``Authorization: Bearer``.
"""

from __future__ import annotations

import os
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime
from typing import Any, Self

import httpx
from prefect.blocks.system import Secret

from flows._transform import TransformResult

SUPABASE_BLOCK_NAME = os.environ.get("TABLOID_SUPABASE_BLOCK", "tabloid-supabase")
UPSERT_CHUNK_SIZE = 200
REQUEST_TIMEOUT_SECONDS = 30.0
ERROR_BODY_LIMIT = 500


class SupabaseRestError(RuntimeError):
    """Raised when a PostgREST request fails."""


def parse_credentials(data: Any) -> tuple[str, str]:
    """Extract the Supabase URL and API key from a secret value.

    ``secret_key`` is the expected field (Supabase's new secret API key, or a
    legacy service-role JWT); ``service_role_key``, ``key`` and
    ``SUPABASE_SERVICE_ROLE_KEY`` are accepted as aliases.
    """
    if not isinstance(data, dict):
        raise TypeError(
            "The Supabase secret block must hold an object with 'url' and "
            "'secret_key'."
        )
    url = data.get("url") or data.get("SUPABASE_URL")
    key = (
        data.get("secret_key")
        or data.get("service_role_key")
        or data.get("key")
        or data.get("SUPABASE_SERVICE_ROLE_KEY")
    )
    if not isinstance(url, str) or not url.strip():
        raise ValueError("The Supabase secret block is missing 'url'.")
    if not isinstance(key, str) or not key.strip():
        raise ValueError(
            "The Supabase secret block is missing 'secret_key' (or 'service_role_key')."
        )
    return url.strip().rstrip("/"), key.strip()


def load_supabase_credentials(block_name: str | None = None) -> tuple[str, str]:
    secret = Secret.load(block_name or SUPABASE_BLOCK_NAME)
    return parse_credentials(secret.get())


def build_auth_headers(secret_key: str) -> dict[str, str]:
    """Build PostgREST auth headers for new secret keys or legacy JWT keys."""
    headers = {
        "apikey": secret_key,
        "Accept": "application/json",
        "Content-Type": "application/json",
    }
    # New sb_secret_... keys are opaque and must only be sent on ``apikey``.
    # Legacy service_role JWTs still authenticate through a bearer token too.
    if not secret_key.startswith("sb_secret_"):
        headers["Authorization"] = f"Bearer {secret_key}"
    return headers


class SupabaseRestClient:
    """Minimal PostgREST upsert client built on ``httpx``."""

    def __init__(
        self,
        url: str,
        secret_key: str,
        *,
        http_client: httpx.Client | None = None,
        timeout: float = REQUEST_TIMEOUT_SECONDS,
    ) -> None:
        self.rest_url = f"{url.rstrip('/')}/rest/v1"
        self._headers = build_auth_headers(secret_key)
        self._owns_client = http_client is None
        self._client = http_client or httpx.Client(timeout=timeout)

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    def upsert(
        self,
        table: str,
        rows: list[dict[str, Any]],
        *,
        on_conflict: str,
        returning: str | None = None,
    ) -> list[dict[str, Any]]:
        if not rows:
            return []

        params: dict[str, str] = {"on_conflict": on_conflict}
        headers = dict(self._headers)
        prefer = ["resolution=merge-duplicates"]
        if returning:
            params["select"] = returning
            prefer.append("return=representation")
        else:
            prefer.append("return=minimal")
        headers["Prefer"] = ",".join(prefer)

        try:
            response = self._client.post(
                f"{self.rest_url}/{table}",
                params=params,
                headers=headers,
                json=rows,
            )
        except httpx.HTTPError as exc:
            raise SupabaseRestError(
                f"Supabase {table} upsert request failed: {exc}"
            ) from exc

        if response.status_code >= 400:
            detail = response.text[:ERROR_BODY_LIMIT]
            raise SupabaseRestError(
                f"Supabase {table} upsert failed with HTTP "
                f"{response.status_code}: {detail}"
            )
        if not returning:
            return []

        try:
            payload = response.json()
        except ValueError as exc:
            raise SupabaseRestError(
                f"Supabase {table} upsert returned a non-JSON response."
            ) from exc
        if not isinstance(payload, list):
            raise SupabaseRestError(
                f"Supabase {table} upsert returned an unexpected payload: "
                f"{type(payload).__name__}"
            )
        return payload


def create_supabase_rest_client(block_name: str | None = None) -> SupabaseRestClient:
    url, secret_key = load_supabase_credentials(block_name)
    return SupabaseRestClient(url, secret_key)


def _chunks(rows: Sequence[dict[str, Any]], size: int) -> Iterator[list[dict[str, Any]]]:
    for start in range(0, len(rows), size):
        yield list(rows[start : start + size])


def _utc_timestamp(value: datetime | str | None) -> str:
    if value is None:
        return datetime.now(UTC).isoformat()
    if isinstance(value, str):
        return value
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.astimezone(UTC).isoformat()


def upsert_transformed(
    result: TransformResult,
    *,
    client: SupabaseRestClient | None = None,
    seen_at: datetime | str | None = None,
) -> dict[str, int]:
    """Upsert stores, flyers, and flyer/store links; returns affected row counts."""
    counts = {
        "stores_upserted": len(result.stores),
        "flyers_upserted": len(result.flyers),
        "flyer_stores_upserted": len(result.flyer_stores),
    }
    if not (result.stores or result.flyers or result.flyer_stores):
        return counts

    owns_client = client is None
    if client is None:
        client = create_supabase_rest_client()

    try:
        timestamp = _utc_timestamp(seen_at)

        store_ids: dict[str, str] = {}
        store_rows = [{**row, "last_seen_at": timestamp} for row in result.stores]
        for chunk in _chunks(store_rows, UPSERT_CHUNK_SIZE):
            records = client.upsert(
                "stores",
                chunk,
                on_conflict="source,source_key",
                returning="id,source_key",
            )
            for record in records:
                store_ids[record["source_key"]] = record["id"]

        missing_stores = [
            row["source_key"]
            for row in result.stores
            if row["source_key"] not in store_ids
        ]
        if missing_stores:
            raise SupabaseRestError(
                f"Supabase did not return ids for {len(missing_stores)} store(s): "
                f"{missing_stores[:5]}"
            )

        flyer_ids: dict[str, str] = {}
        flyer_rows = [{**row, "last_seen_at": timestamp} for row in result.flyers]
        for chunk in _chunks(flyer_rows, UPSERT_CHUNK_SIZE):
            records = client.upsert(
                "flyers",
                chunk,
                on_conflict="source,source_key",
                returning="id,source_key",
            )
            for record in records:
                flyer_ids[record["source_key"]] = record["id"]

        missing_flyers = [
            row["source_key"]
            for row in result.flyers
            if row["source_key"] not in flyer_ids
        ]
        if missing_flyers:
            raise SupabaseRestError(
                f"Supabase did not return ids for {len(missing_flyers)} flyer(s): "
                f"{missing_flyers[:5]}"
            )

        link_rows: list[dict[str, Any]] = []
        for link in result.flyer_stores:
            flyer_key = link["flyer_source_key"]
            store_key = link["store_source_key"]
            try:
                flyer_id = flyer_ids[flyer_key]
                store_id = store_ids[store_key]
            except KeyError as exc:
                raise SupabaseRestError(
                    f"Missing id for flyer/store link {flyer_key!r} -> {store_key!r}"
                ) from exc
            link_rows.append(
                {
                    "flyer_id": flyer_id,
                    "store_id": store_id,
                    "last_seen_at": timestamp,
                }
            )

        for chunk in _chunks(link_rows, UPSERT_CHUNK_SIZE):
            client.upsert(
                "flyer_stores",
                chunk,
                on_conflict="flyer_id,store_id",
            )

        return counts
    finally:
        if owns_client:
            client.close()
