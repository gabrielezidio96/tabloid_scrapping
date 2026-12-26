"""Orchestration engine for cached, deduplicated flyer page extraction."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import date
from typing import Any, Protocol

from flows._ai import AIRequestError
from flows._candidates import FlyerCandidate, PageRef, discover_candidates
from flows._extraction import (
    ExtractionError,
    PageExtraction,
    PageExtractor,
)
from flows._extraction_store import (
    AppliedExtraction,
    AppliedPage,
    FlyerRecord,
    build_apply_payload,
)
from flows._media import RenderedPage, flyer_content_hash
from flows._supabase import SupabaseRestError

PREVIEW_POST_LIMIT = 20
WARNING_LIMIT = 50


class ExtractionStore(Protocol):
    def resolve_flyers(
        self, source: str, source_keys: Sequence[str]
    ) -> dict[str, FlyerRecord]: ...

    def get_applied(
        self, flyer_ids: Sequence[str]
    ) -> dict[str, AppliedExtraction]: ...

    def get_cached_pages(
        self, page_hashes: Sequence[str], extractor_version: str
    ) -> dict[str, PageExtraction]: ...

    def save_cached_page(
        self, page_hash: str, outcome: Any, extractor: PageExtractor
    ) -> None: ...

    def apply_flyer(self, payload: dict[str, Any]) -> dict[str, int]: ...


class MediaLoader(Protocol):
    def load(self, pages: tuple[PageRef, ...]) -> list[RenderedPage]: ...


@dataclass
class _WorkItem:
    candidate: FlyerCandidate
    flyer: FlyerRecord
    pages: list[RenderedPage]
    content_hash: str

    @property
    def page_hashes(self) -> list[str]:
        return [page.content_hash for page in self.pages]


def build_preview_rows(
    source: str,
    feed_key: str,
    posts: Sequence[dict[str, Any]],
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for post in posts:
        prices = post.get("prices") or []
        rows.append(
            {
                "source": source,
                "feed": feed_key,
                "flyer": post.get("flyer_source_key"),
                "page": post.get("page_number"),
                "title": post.get("title"),
                "size": post.get("size_text"),
                "prices": " | ".join(
                    f"{price['label']}: R$ {price['amount_cents'] / 100:.2f} "
                    f"({price['basis']})"
                    for price in prices
                ),
            }
        )
    return rows


def _short_error(exc: BaseException, limit: int = 400) -> str:
    text = f"{type(exc).__name__}: {exc}"
    return text if len(text) <= limit else text[:limit] + "..."


def run_extraction(
    items: list[dict[str, Any]],
    *,
    source: str,
    feed_key: str,
    store: ExtractionStore,
    media_loader: MediaLoader,
    extractor: PageExtractor,
    today: date,
    force: bool = False,
    include_expired: bool = False,
    limit: int | None = None,
    log: Callable[..., Any] | None = None,
) -> dict[str, Any]:
    """Extract every unique, current flyer in a feed, reusing cached pages."""
    discovery = discover_candidates(items, source=source)
    skipped: list[dict[str, Any]] = [
        {
            "flyer_key": issue.flyer_source_key,
            "reasons": list(issue.reasons),
        }
        for issue in discovery.skipped
    ]
    failures: list[dict[str, Any]] = []
    warnings: list[str] = []
    warning_count = 0
    preview_posts: list[dict[str, Any]] = []
    flyer_results: list[dict[str, Any]] = []

    summary: dict[str, Any] = {
        "source": source,
        "feed_key": feed_key,
        "model": extractor.model,
        "provider": extractor.provider,
        "extractor_version": extractor.extractor_version,
        "items_read": discovery.items_read,
        "candidates": len(discovery.candidates),
        "flyers_selected": 0,
        "flyers_applied": 0,
        "flyers_already_current": 0,
        "flyers_failed": 0,
        "pages_unique": 0,
        "pages_cache_hits": 0,
        "pages_extracted": 0,
        "pages_failed": 0,
        "cache_write_failures": 0,
        "posts_saved": 0,
        "prices_saved": 0,
        "warnings_count": 0,
        "skipped": skipped,
        "failures": failures,
        "warnings": warnings,
        "flyer_results": flyer_results,
        "preview_posts": preview_posts,
    }

    def note_warning(message: str) -> None:
        nonlocal warning_count
        warning_count += 1
        if len(warnings) < WARNING_LIMIT:
            warnings.append(message)

    if not discovery.candidates:
        summary["warnings_count"] = warning_count
        return summary

    resolved = store.resolve_flyers(
        source, [candidate.flyer_source_key for candidate in discovery.candidates]
    )

    candidates_with_flyers: list[tuple[FlyerCandidate, FlyerRecord]] = []
    for candidate in discovery.candidates:
        flyer = resolved.get(candidate.flyer_source_key)
        if flyer is None:
            skipped.append(
                {
                    "flyer_key": candidate.flyer_source_key,
                    "reasons": ["flyer is not loaded in Supabase"],
                }
            )
            continue
        if not include_expired and flyer.end_date < today.isoformat():
            skipped.append(
                {
                    "flyer_key": candidate.flyer_source_key,
                    "reasons": [f"expired on {flyer.end_date}"],
                }
            )
            continue
        candidates_with_flyers.append((candidate, flyer))

    if limit is not None:
        limited = max(0, limit)
        for candidate, _flyer in candidates_with_flyers[limited:]:
            skipped.append(
                {
                    "flyer_key": candidate.flyer_source_key,
                    "reasons": [f"not selected because limit={limited}"],
                }
            )
        candidates_with_flyers = candidates_with_flyers[:limited]

    summary["flyers_selected"] = len(candidates_with_flyers)
    if not candidates_with_flyers:
        summary["warnings_count"] = warning_count
        return summary

    applied_records = store.get_applied(
        [flyer.id for _candidate, flyer in candidates_with_flyers]
    )

    work_items: list[_WorkItem] = []
    for candidate, flyer in candidates_with_flyers:
        try:
            pages = media_loader.load(candidate.pages)
        except Exception as exc:  # noqa: BLE001 - one bad flyer must not stop the batch
            summary["flyers_failed"] += 1
            failures.append(
                {
                    "flyer_key": candidate.flyer_source_key,
                    "stage": "media",
                    "error": _short_error(exc),
                }
            )
            flyer_results.append(
                {
                    "flyer_key": candidate.flyer_source_key,
                    "status": "failed",
                    "stage": "media",
                }
            )
            if log:
                log(
                    "Flyer %s failed while loading media: %s",
                    candidate.flyer_source_key,
                    _short_error(exc),
                )
            continue

        content_hash = flyer_content_hash(pages)
        applied = applied_records.get(flyer.id)
        if (
            not force
            and applied is not None
            and applied.extractor_version == extractor.extractor_version
            and applied.content_hash == content_hash
        ):
            summary["flyers_already_current"] += 1
            flyer_results.append(
                {
                    "flyer_key": candidate.flyer_source_key,
                    "status": "current",
                    "pages": len(pages),
                }
            )
            continue
        work_items.append(
            _WorkItem(
                candidate=candidate,
                flyer=flyer,
                pages=pages,
                content_hash=content_hash,
            )
        )

    if not work_items:
        summary["warnings_count"] = warning_count
        return summary

    page_lookup: dict[str, RenderedPage] = {}
    for item in work_items:
        for page in item.pages:
            page_lookup.setdefault(page.content_hash, page)
    summary["pages_unique"] = len(page_lookup)

    page_results: dict[str, PageExtraction] = {}
    if not force:
        cached = store.get_cached_pages(
            list(page_lookup), extractor.extractor_version
        )
        page_results.update(cached)
        summary["pages_cache_hits"] = len(cached)

    page_failures: dict[str, str] = {}
    for page_hash, page in page_lookup.items():
        if page_hash in page_results:
            continue
        if log:
            log(
                "Extracting page %s (%sx%s, %s bytes) with %s",
                page_hash[:12],
                page.width,
                page.height,
                len(page.image_bytes),
                extractor.model,
            )
        try:
            outcome = extractor.extract(page)
        except (AIRequestError, ExtractionError) as exc:
            page_failures[page_hash] = _short_error(exc)
            summary["pages_failed"] += 1
            failures.append(
                {
                    "page_hash": page_hash,
                    "stage": "extract",
                    "error": page_failures[page_hash],
                }
            )
            if log:
                log("Page %s failed: %s", page_hash[:12], page_failures[page_hash])
            continue

        page_results[page_hash] = outcome.extraction
        summary["pages_extracted"] += 1
        for warning in outcome.extraction.warnings:
            note_warning(f"page {page_hash[:12]}: {warning}")
        try:
            store.save_cached_page(page_hash, outcome, extractor)
        except SupabaseRestError as exc:
            error = _short_error(exc)
            summary["cache_write_failures"] += 1
            note_warning(f"page {page_hash[:12]} was extracted but not cached: {error}")
            failures.append(
                {
                    "page_hash": page_hash,
                    "stage": "cache",
                    "error": error,
                }
            )
            if log:
                log(
                    "Caching page %s failed (offers will still be applied): %s",
                    page_hash[:12],
                    error,
                )

    for item in work_items:
        failed_pages = [
            (index + 1, page_failures[page_hash])
            for index, page_hash in enumerate(item.page_hashes)
            if page_hash in page_failures
        ]
        if failed_pages:
            summary["flyers_failed"] += 1
            page_number, error = failed_pages[0]
            failures.append(
                {
                    "flyer_key": item.candidate.flyer_source_key,
                    "stage": "extract",
                    "page_number": page_number,
                    "error": error,
                }
            )
            flyer_results.append(
                {
                    "flyer_key": item.candidate.flyer_source_key,
                    "status": "failed",
                    "stage": "extract",
                    "page_number": page_number,
                }
            )
            continue

        applied_pages = [
            AppliedPage(
                page_number=index + 1,
                page_hash=page.content_hash,
                extraction=page_results[page.content_hash],
            )
            for index, page in enumerate(item.pages)
        ]
        payload = build_apply_payload(
            flyer_id=item.flyer.id,
            content_hash=item.content_hash,
            page_hashes=item.page_hashes,
            pages=applied_pages,
            extractor=extractor,
        )
        try:
            counts = store.apply_flyer(payload)
        except (SupabaseRestError, RuntimeError) as exc:
            summary["flyers_failed"] += 1
            failures.append(
                {
                    "flyer_key": item.candidate.flyer_source_key,
                    "stage": "apply",
                    "error": _short_error(exc),
                }
            )
            flyer_results.append(
                {
                    "flyer_key": item.candidate.flyer_source_key,
                    "status": "failed",
                    "stage": "apply",
                }
            )
            if log:
                log(
                    "Applying extraction for %s failed: %s",
                    item.candidate.flyer_source_key,
                    _short_error(exc),
                )
            continue

        summary["flyers_applied"] += 1
        summary["posts_saved"] += counts["posts"]
        summary["prices_saved"] += counts["prices"]
        flyer_results.append(
            {
                "flyer_key": item.candidate.flyer_source_key,
                "status": "applied",
                "pages": len(item.pages),
                "posts": counts["posts"],
                "prices": counts["prices"],
            }
        )
        if log:
            log(
                "Applied %s posts and %s prices to flyer %s",
                counts["posts"],
                counts["prices"],
                item.candidate.flyer_source_key,
            )

        for post in payload["posts"]:
            if len(preview_posts) >= PREVIEW_POST_LIMIT:
                break
            preview_posts.append(
                {
                    **post,
                    "flyer_source_key": item.candidate.flyer_source_key,
                }
            )

    summary["warnings_count"] = warning_count
    return summary
