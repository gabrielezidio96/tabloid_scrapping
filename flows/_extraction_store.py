"""Supabase persistence for AI page caches, applied flyer extractions, and posts."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from flows._extraction import (
    PageExtraction,
    PageExtractionOutcome,
    PageExtractor,
)
from flows._supabase import SupabaseRestClient

QUERY_CHUNK_SIZE = 50
APPLY_RPC = "apply_flyer_extraction"


@dataclass(frozen=True)
class FlyerRecord:
    id: str
    source_key: str
    end_date: str


@dataclass(frozen=True)
class AppliedExtraction:
    extractor_version: str
    content_hash: str


@dataclass(frozen=True)
class AppliedPage:
    page_number: int
    page_hash: str
    extraction: PageExtraction


def _chunks(values: Sequence[str], size: int = QUERY_CHUNK_SIZE) -> list[list[str]]:
    return [list(values[start : start + size]) for start in range(0, len(values), size)]


def build_apply_payload(
    *,
    flyer_id: str,
    content_hash: str,
    page_hashes: Sequence[str],
    pages: Sequence[AppliedPage],
    extractor: PageExtractor,
) -> dict[str, Any]:
    """Build the JSON payload consumed by ``apply_flyer_extraction``."""
    posts: list[dict[str, Any]] = []
    price_count = 0
    for page in pages:
        for position, offer in enumerate(page.extraction.offers):
            prices: list[dict[str, Any]] = []
            for price_position, price in enumerate(offer.prices):
                prices.append(
                    {
                        "position": price_position,
                        "label": price.label,
                        "kind": price.kind,
                        "amount_cents": price.amount_cents,
                        "currency": price.currency,
                        "basis": price.basis,
                        "conditions": price.conditions,
                        "raw_text": price.raw_text,
                    }
                )
            price_count += len(prices)
            posts.append(
                {
                    "page_hash": page.page_hash,
                    "page_number": page.page_number,
                    "position": position,
                    "title": offer.title,
                    "brand": offer.brand,
                    "size_text": offer.size_text,
                    "package_quantity": offer.package_quantity,
                    "package_unit": offer.package_unit,
                    "validity_text": offer.validity_text,
                    "conditions": offer.conditions,
                    "evidence_text": offer.evidence_text,
                    "prices": prices,
                }
            )

    return {
        "flyer_id": flyer_id,
        "extractor_version": extractor.extractor_version,
        "content_hash": content_hash,
        "provider": extractor.provider,
        "model": extractor.model,
        "prompt_version": extractor.prompt_version,
        "schema_version": extractor.schema_version,
        "page_hashes": list(page_hashes),
        "posts": posts,
        "expected_posts": len(posts),
        "expected_prices": price_count,
    }


class SupabaseExtractionStore:
    """Thin typed wrapper around the PostgREST operations used by extraction."""

    def __init__(
        self,
        client: SupabaseRestClient,
        *,
        chunk_size: int = QUERY_CHUNK_SIZE,
    ) -> None:
        self.client = client
        self.chunk_size = max(1, chunk_size)

    def resolve_flyers(
        self, source: str, source_keys: Sequence[str]
    ) -> dict[str, FlyerRecord]:
        records: dict[str, FlyerRecord] = {}
        for chunk in _chunks(list(dict.fromkeys(source_keys)), self.chunk_size):
            rows = self.client.select(
                "flyers",
                params={
                    "select": "id,source_key,end_date",
                    "source": f"eq.{source}",
                    "source_key": f"in.({','.join(chunk)})",
                },
            )
            for row in rows:
                records[row["source_key"]] = FlyerRecord(
                    id=row["id"],
                    source_key=row["source_key"],
                    end_date=str(row["end_date"]),
                )
        return records

    def get_applied(
        self, flyer_ids: Sequence[str]
    ) -> dict[str, AppliedExtraction]:
        records: dict[str, AppliedExtraction] = {}
        for chunk in _chunks(list(dict.fromkeys(flyer_ids)), self.chunk_size):
            rows = self.client.select(
                "flyer_extractions",
                params={
                    "select": "flyer_id,extractor_version,content_hash",
                    "flyer_id": f"in.({','.join(chunk)})",
                },
            )
            for row in rows:
                records[row["flyer_id"]] = AppliedExtraction(
                    extractor_version=row["extractor_version"],
                    content_hash=row["content_hash"],
                )
        return records

    def get_cached_pages(
        self,
        page_hashes: Sequence[str],
        extractor_version: str,
    ) -> dict[str, PageExtraction]:
        cached: dict[str, PageExtraction] = {}
        for chunk in _chunks(list(dict.fromkeys(page_hashes)), self.chunk_size):
            rows = self.client.select(
                "ai_page_extractions",
                params={
                    "select": "page_hash,result",
                    "extractor_version": f"eq.{extractor_version}",
                    "page_hash": f"in.({','.join(chunk)})",
                },
            )
            for row in rows:
                result = row.get("result")
                if isinstance(result, dict):
                    cached[row["page_hash"]] = PageExtraction.from_result(result)
        return cached

    def save_cached_page(
        self,
        page_hash: str,
        outcome: PageExtractionOutcome,
        extractor: PageExtractor,
    ) -> None:
        self.client.upsert(
            "ai_page_extractions",
            [
                {
                    "page_hash": page_hash,
                    "extractor_version": extractor.extractor_version,
                    "provider": extractor.provider,
                    "model": extractor.model,
                    "prompt_version": extractor.prompt_version,
                    "schema_version": extractor.schema_version,
                    "result": outcome.extraction.to_result(),
                    "raw_response": outcome.raw_response,
                    "usage": outcome.usage,
                }
            ],
            on_conflict="page_hash,extractor_version",
        )

    def apply_flyer(self, payload: dict[str, Any]) -> dict[str, int]:
        result = self.client.rpc(APPLY_RPC, {"p_payload": payload})
        if not isinstance(result, dict):
            raise RuntimeError(  # noqa: TRY004 - database returned an unexpected RPC result shape
                "apply_flyer_extraction returned an unexpected payload; "
                "the database may be missing the migration."
            )
        return {
            "posts": int(result.get("posts", 0)),
            "prices": int(result.get("prices", 0)),
        }
