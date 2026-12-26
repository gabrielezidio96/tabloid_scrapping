from __future__ import annotations

import hashlib
from datetime import date
from typing import Any

from flows._ai import AIRequestError
from flows._candidates import PageRef
from flows._extract_engine import run_extraction
from flows._extraction import (
    NormalizedOffer,
    NormalizedPrice,
    PageExtraction,
    PageExtractionOutcome,
)
from flows._extraction_store import (
    AppliedExtraction,
    FlyerRecord,
)
from flows._media import MediaError, RenderedPage, flyer_content_hash
from flows._supabase import SupabaseRestError

TODAY = date(2026, 12, 23)
MODEL_A = "model-a"
MODEL_B = "model-b"


def _page_hash(url: str) -> str:
    return hashlib.sha256(url.encode("utf-8")).hexdigest()


class FakeMediaLoader:
    def __init__(self) -> None:
        self.load_calls = 0
        self.fail_urls: set[str] = set()

    def page(self, url: str) -> RenderedPage:
        return RenderedPage(
            kind="image",
            source_url=url,
            page_in_source=1,
            width=10,
            height=20,
            image_bytes=b"image",
            content_hash=_page_hash(url),
        )

    def load(self, pages: tuple[PageRef, ...]) -> list[RenderedPage]:
        self.load_calls += 1
        if any(ref.url in self.fail_urls for ref in pages):
            raise MediaError("download failed")
        return [self.page(ref.url) for ref in pages]


def _offer(title: str, amount_cents: int = 1000) -> NormalizedOffer:
    return NormalizedOffer(
        title=title,
        brand=None,
        size_text="Pacote 1kg",
        package_quantity=1.0,
        package_unit="kg",
        validity_text=None,
        conditions=None,
        evidence_text=title,
        prices=(
            NormalizedPrice(
                label="Preço",
                kind="regular",
                amount_cents=amount_cents,
                currency="BRL",
                basis="each",
                conditions=None,
                raw_text=f"{amount_cents / 100:.2f}",
            ),
        ),
    )


class FakeExtractor:
    provider = "fake"
    prompt_version = "1"
    schema_version = "1"

    def __init__(
        self,
        *,
        model: str = MODEL_A,
        fail_hashes: set[str] | None = None,
    ) -> None:
        self.model = model
        self.fail_hashes = fail_hashes or set()
        self.calls: list[str] = []

    @property
    def extractor_version(self) -> str:
        return f"{self.provider}:{self.model}:prompt-1:schema-1"

    def extract(self, page: RenderedPage) -> PageExtractionOutcome:
        self.calls.append(page.content_hash)
        if page.content_hash in self.fail_hashes:
            raise AIRequestError("model unavailable", retryable=True)
        offer = _offer(f"Offer on {page.content_hash[:6]}", 1000 + len(self.calls))
        return PageExtractionOutcome(
            extraction=PageExtraction(offers=(offer,)),
            raw_response={"message": {"content": "{}"}},
            usage={"total_tokens": 5},
            attempts=1,
        )


class FakeStore:
    def __init__(self) -> None:
        self.flyers: dict[str, FlyerRecord] = {}
        self.applied: dict[str, AppliedExtraction] = {}
        self.cache: dict[tuple[str, str], PageExtraction] = {}
        self.saved: list[tuple[str, str, int]] = []
        self.payloads: list[dict[str, Any]] = []
        self.fail_apply_ids: set[str] = set()
        self.fail_cache_save = False

    def add_flyer(
        self,
        key: str,
        *,
        end_date: str = "2026-12-24",
        flyer_id: str | None = None,
    ) -> FlyerRecord:
        record = FlyerRecord(
            id=flyer_id or f"flyer:{key}",
            source_key=key,
            end_date=end_date,
        )
        self.flyers[key] = record
        return record

    def resolve_flyers(self, source, source_keys):
        return {
            key: self.flyers[key] for key in source_keys if key in self.flyers
        }

    def get_applied(self, flyer_ids):
        return {
            flyer_id: self.applied[flyer_id]
            for flyer_id in flyer_ids
            if flyer_id in self.applied
        }

    def get_cached_pages(self, page_hashes, extractor_version):
        return {
            page_hash: self.cache[(extractor_version, page_hash)]
            for page_hash in page_hashes
            if (extractor_version, page_hash) in self.cache
        }

    def save_cached_page(self, page_hash, outcome, extractor):
        if self.fail_cache_save:
            raise SupabaseRestError("cache unavailable")
        self.cache[(extractor.extractor_version, page_hash)] = outcome.extraction
        self.saved.append((extractor.extractor_version, page_hash, outcome.attempts))

    def apply_flyer(self, payload):
        flyer_id = payload["flyer_id"]
        if flyer_id in self.fail_apply_ids:
            raise SupabaseRestError("apply failed")
        self.payloads.append(payload)
        self.applied[flyer_id] = AppliedExtraction(
            extractor_version=payload["extractor_version"],
            content_hash=payload["content_hash"],
        )
        return {
            "posts": payload["expected_posts"],
            "prices": payload["expected_prices"],
        }


def _run(
    items,
    store: FakeStore,
    media: FakeMediaLoader,
    extractor: FakeExtractor,
    **kwargs,
):
    return run_extraction(
        items,
        source="tenda",
        feed_key="tenda/run-1.jsonl",
        store=store,
        media_loader=media,
        extractor=extractor,
        today=TODAY,
        **kwargs,
    )


def test_shared_flyer_is_one_candidate_but_both_pages_are_extracted(tenda_item):
    store = FakeStore()
    store.add_flyer("id:3850")
    media = FakeMediaLoader()
    extractor = FakeExtractor()

    summary = _run(
        [
            tenda_item(code="CT62", name="Leme"),
            tenda_item(code="CT59", name="Matão"),
        ],
        store,
        media,
        extractor,
    )

    assert summary["items_read"] == 2
    assert summary["candidates"] == 1
    assert summary["pages_unique"] == 2
    assert summary["pages_extracted"] == 2
    assert summary["flyers_applied"] == 1
    assert summary["posts_saved"] == 2
    assert summary["prices_saved"] == 2
    assert len(extractor.calls) == 2
    assert len(store.payloads) == 1
    payload = store.payloads[0]
    assert payload["flyer_id"] == "flyer:id:3850"
    assert [post["page_number"] for post in payload["posts"]] == [1, 2]


def test_identical_content_under_two_flyer_keys_calls_ai_once(tenda_item):
    store = FakeStore()
    store.add_flyer("id:3850")
    store.add_flyer("id:9999")
    media = FakeMediaLoader()
    extractor = FakeExtractor()

    summary = _run(
        [
            tenda_item(flyer_id="3850", code="CT62"),
            tenda_item(flyer_id="9999", code="CT59"),
        ],
        store,
        media,
        extractor,
    )

    assert summary["candidates"] == 2
    assert summary["pages_unique"] == 2
    assert summary["pages_extracted"] == 2
    assert summary["flyers_applied"] == 2
    assert len(extractor.calls) == 2
    assert len(store.payloads) == 2
    assert store.payloads[0]["flyer_id"] != store.payloads[1]["flyer_id"]


def test_cached_pages_are_applied_to_a_flyer_without_ai(tenda_item):
    store = FakeStore()
    store.add_flyer("id:3850")
    extractor = FakeExtractor()
    media = FakeMediaLoader()
    for url in (
        "https://cdn.example/tenda-page-1.jpg",
        "https://cdn.example/tenda-page-2.jpg",
    ):
        store.cache[(extractor.extractor_version, _page_hash(url))] = PageExtraction(
            offers=(_offer(f"Cached {url[-5:]}", 1234),)
        )

    summary = _run([tenda_item()], store, media, extractor)

    assert extractor.calls == []
    assert summary["pages_cache_hits"] == 2
    assert summary["pages_extracted"] == 0
    assert summary["flyers_applied"] == 1
    assert summary["posts_saved"] == 2
    assert len(store.payloads) == 1
    assert store.payloads[0]["posts"][0]["title"] == "Cached 1.jpg"


def test_already_current_flyer_skips_media_and_ai(tenda_item):
    store = FakeStore()
    flyer = store.add_flyer("id:3850")
    media = FakeMediaLoader()
    extractor = FakeExtractor()
    content_hash = flyer_content_hash(
        [
            media.page("https://cdn.example/tenda-page-1.jpg"),
            media.page("https://cdn.example/tenda-page-2.jpg"),
        ]
    )
    store.applied[flyer.id] = AppliedExtraction(
        extractor_version=extractor.extractor_version,
        content_hash=content_hash,
    )

    summary = _run([tenda_item()], store, media, extractor)

    assert summary["flyers_already_current"] == 1
    assert summary["flyers_applied"] == 0
    assert media.load_calls == 1  # content must be hashed to verify it is unchanged
    assert extractor.calls == []
    assert store.payloads == []


def test_model_change_extracts_once_then_becomes_current(tenda_item):
    store = FakeStore()
    flyer = store.add_flyer("id:3850")
    media = FakeMediaLoader()
    old_extractor = FakeExtractor(model=MODEL_A)
    content_hash = flyer_content_hash(
        [
            media.page("https://cdn.example/tenda-page-1.jpg"),
            media.page("https://cdn.example/tenda-page-2.jpg"),
        ]
    )
    store.applied[flyer.id] = AppliedExtraction(
        extractor_version=old_extractor.extractor_version,
        content_hash=content_hash,
    )

    new_extractor = FakeExtractor(model=MODEL_B)
    first = _run([tenda_item()], store, media, new_extractor)

    assert first["pages_extracted"] == 2
    assert first["flyers_applied"] == 1
    assert store.payloads[0]["model"] == MODEL_B
    assert store.applied[flyer.id].extractor_version == new_extractor.extractor_version

    calls_after_first = len(new_extractor.calls)
    second = _run([tenda_item()], store, media, new_extractor)

    assert second["flyers_already_current"] == 1
    assert second["pages_extracted"] == 0
    assert len(new_extractor.calls) == calls_after_first


def test_force_bypasses_current_flyer_and_page_cache(tenda_item):
    store = FakeStore()
    flyer = store.add_flyer("id:3850")
    media = FakeMediaLoader()
    extractor = FakeExtractor()
    pages = [
        media.page("https://cdn.example/tenda-page-1.jpg"),
        media.page("https://cdn.example/tenda-page-2.jpg"),
    ]
    store.applied[flyer.id] = AppliedExtraction(
        extractor_version=extractor.extractor_version,
        content_hash=flyer_content_hash(pages),
    )
    for page in pages:
        store.cache[(extractor.extractor_version, page.content_hash)] = PageExtraction(
            offers=(_offer("old", 1),)
        )

    summary = _run([tenda_item()], store, media, extractor, force=True)

    assert summary["pages_cache_hits"] == 0
    assert summary["pages_extracted"] == 2
    assert summary["flyers_applied"] == 1
    assert len(extractor.calls) == 2
    assert len(store.saved) == 2


def test_failed_page_does_not_replace_posts_and_other_flyer_still_applies(tenda_item):
    store = FakeStore()
    broken = store.add_flyer("id:3850")
    healthy = store.add_flyer("id:9999")
    store.applied[broken.id] = AppliedExtraction(
        extractor_version="previous",
        content_hash="previous-content",
    )
    broken_second_page = _page_hash("https://cdn.example/tenda-page-2.jpg")
    media = FakeMediaLoader()
    extractor = FakeExtractor(fail_hashes={broken_second_page})

    healthy_item = tenda_item(flyer_id="9999", code="CT59")
    healthy_item["pages"][0]["url"] = "https://cdn.example/healthy-page-1.jpg"
    healthy_item["pages"][1]["url"] = "https://cdn.example/healthy-page-2.jpg"
    items = [
        tenda_item(flyer_id="3850", code="CT62"),
        healthy_item,
    ]
    summary = _run(items, store, media, extractor)

    assert summary["flyers_failed"] == 1
    assert summary["flyers_applied"] == 1
    assert summary["pages_failed"] == 1
    assert [payload["flyer_id"] for payload in store.payloads] == [healthy.id]
    assert store.applied[broken.id].extractor_version == "previous"
    assert any(failure["stage"] == "extract" for failure in summary["failures"])
    # The successful first page of the broken flyer is cached for a later retry;
    # the healthy flyer's two pages are cached as well.
    saved_hashes = [page_hash for _version, page_hash, _attempts in store.saved]
    assert _page_hash("https://cdn.example/tenda-page-1.jpg") in saved_hashes
    assert broken_second_page not in saved_hashes
    assert len(store.saved) == 3


def test_cache_write_failure_still_applies_posts(tenda_item):
    store = FakeStore()
    store.add_flyer("id:3850")
    store.fail_cache_save = True

    summary = _run([tenda_item()], store, FakeMediaLoader(), FakeExtractor())

    assert summary["flyers_applied"] == 1
    assert summary["posts_saved"] == 2
    assert summary["pages_failed"] == 0
    assert summary["cache_write_failures"] == 2
    assert summary["warnings_count"] >= 2


def test_apply_failure_does_not_mark_flyer_current(tenda_item):
    store = FakeStore()
    flyer = store.add_flyer("id:3850")
    store.fail_apply_ids.add(flyer.id)
    summary = _run([tenda_item()], store, FakeMediaLoader(), FakeExtractor())

    assert summary["flyers_failed"] == 1
    assert summary["flyers_applied"] == 0
    assert flyer.id not in store.applied
    assert summary["failures"][-1]["stage"] == "apply"


def test_expired_unresolved_and_limited_flyers_are_skipped_without_ai(tenda_item):
    store = FakeStore()
    store.add_flyer("id:1")
    store.add_flyer("id:2")
    store.add_flyer("id:3", end_date="2026-12-01")
    media = FakeMediaLoader()
    extractor = FakeExtractor()
    items = [
        tenda_item(flyer_id="1", code="A"),
        tenda_item(flyer_id="2", code="B"),
        tenda_item(flyer_id="3", code="C"),
        tenda_item(flyer_id="4", code="D"),
    ]

    summary = _run(items, store, media, extractor, limit=1)

    assert summary["flyers_selected"] == 1
    assert summary["flyers_applied"] == 1
    assert len(extractor.calls) == 2
    reasons = {item["flyer_key"]: item["reasons"][0] for item in summary["skipped"]}
    assert reasons["id:4"] == "flyer is not loaded in Supabase"
    assert reasons["id:3"] == "expired on 2026-12-01"
    assert "limit=1" in reasons["id:2"]


def test_include_expired_allows_backfill(tenda_item):
    store = FakeStore()
    store.add_flyer("id:1", end_date="2026-12-01")
    summary = _run(
        [tenda_item(flyer_id="1")],
        store,
        FakeMediaLoader(),
        FakeExtractor(),
        include_expired=True,
    )
    assert summary["flyers_applied"] == 1


def test_conflicting_page_sets_never_reach_ai(tenda_item):
    store = FakeStore()
    store.add_flyer("id:3850")
    media = FakeMediaLoader()
    extractor = FakeExtractor()
    second = tenda_item(code="CT59")
    second["pages"][0]["url"] = "https://cdn.example/other.jpg"

    summary = _run([tenda_item(), second], store, media, extractor)

    assert summary["candidates"] == 0
    assert extractor.calls == []
    assert media.load_calls == 0
    assert summary["skipped"][0]["reasons"] == [
        "conflicting page sets for the same flyer key"
    ]


def test_media_failure_is_isolated_per_flyer(tenda_item):
    store = FakeStore()
    store.add_flyer("id:1")
    store.add_flyer("id:2")
    media = FakeMediaLoader()
    media.fail_urls.add("https://cdn.example/tenda-page-2.jpg")
    # Both flyers share the same media; both fail. Give the healthy flyer one page.
    healthy = tenda_item(flyer_id="2", code="B")
    healthy["pages"] = healthy["pages"][:1]
    extractor = FakeExtractor()

    summary = _run(
        [tenda_item(flyer_id="1", code="A"), healthy],
        store,
        media,
        extractor,
    )

    assert summary["flyers_failed"] == 1
    assert summary["flyers_applied"] == 1
    assert any(failure["stage"] == "media" for failure in summary["failures"])
