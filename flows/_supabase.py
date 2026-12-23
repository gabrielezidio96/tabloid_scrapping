"""Supabase/PostgREST loading for transformed tabloid rows."""

from __future__ import annotations

import os
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime
from typing import Any

from prefect.blocks.system import Secret
from supabase import create_client

from flows._transform import TransformResult

SUPABASE_BLOCK_NAME = os.environ.get("TABLOID_SUPABASE_BLOCK", "tabloid-supabase")
UPSERT_CHUNK_SIZE = 200


def parse_credentials(data: Any) -> tuple[str, str]:
    """Extract the Supabase URL and service-role key from a secret value."""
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


def create_supabase_client(block_name: str | None = None) -> Any:
    url, key = load_supabase_credentials(block_name)
    return create_client(url, key)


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


def _upsert(
    client: Any,
    table: str,
    rows: list[dict[str, Any]],
    *,
    on_conflict: str,
    returning: str | None = None,
) -> list[dict[str, Any]]:
    if not rows:
        return []
    builder = client.table(table).upsert(rows, on_conflict=on_conflict)
    if returning:
        builder = builder.select(returning)
    response = builder.execute()
    return list(getattr(response, "data", None) or [])


def upsert_transformed(
    result: TransformResult,
    *,
    client: Any | None = None,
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

    if client is None:
        client = create_supabase_client()
    timestamp = _utc_timestamp(seen_at)

    store_ids: dict[str, str] = {}
    store_rows = [{**row, "last_seen_at": timestamp} for row in result.stores]
    for chunk in _chunks(store_rows, UPSERT_CHUNK_SIZE):
        records = _upsert(
            client,
            "stores",
            chunk,
            on_conflict="source,source_key",
            returning="id,source_key",
        )
        for record in records:
            store_ids[record["source_key"]] = record["id"]

    missing_stores = [
        row["source_key"] for row in result.stores if row["source_key"] not in store_ids
    ]
    if missing_stores:
        raise RuntimeError(
            f"Supabase did not return ids for {len(missing_stores)} store(s): "
            f"{missing_stores[:5]}"
        )

    flyer_ids: dict[str, str] = {}
    flyer_rows = [{**row, "last_seen_at": timestamp} for row in result.flyers]
    for chunk in _chunks(flyer_rows, UPSERT_CHUNK_SIZE):
        records = _upsert(
            client,
            "flyers",
            chunk,
            on_conflict="source,source_key",
            returning="id,source_key",
        )
        for record in records:
            flyer_ids[record["source_key"]] = record["id"]

    missing_flyers = [
        row["source_key"] for row in result.flyers if row["source_key"] not in flyer_ids
    ]
    if missing_flyers:
        raise RuntimeError(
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
            raise RuntimeError(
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
        _upsert(client, "flyer_stores", chunk, on_conflict="flyer_id,store_id")

    return counts
