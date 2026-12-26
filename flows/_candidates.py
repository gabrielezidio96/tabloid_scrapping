"""Build unique AI-extraction candidates from a raw flyer feed.

A feed contains one item per store/flyer sighting. Branches carrying the same
shared flyer must collapse to one extraction candidate before any AI call.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from flows._transform import flyer_source_key, normalize_date, normalize_text

PAGE_KINDS = frozenset({"image", "pdf"})


@dataclass(frozen=True)
class PageRef:
    kind: str
    url: str


@dataclass(frozen=True)
class FlyerCandidate:
    flyer_source_key: str
    title: str | None
    start_date: str
    end_date: str
    pages: tuple[PageRef, ...]
    item_count: int


@dataclass(frozen=True)
class CandidateIssue:
    flyer_source_key: str
    reasons: tuple[str, ...]


@dataclass
class CandidateDiscovery:
    candidates: list[FlyerCandidate] = field(default_factory=list)
    skipped: list[CandidateIssue] = field(default_factory=list)
    items_read: int = 0


@dataclass
class _Group:
    title: str | None
    start_date: str
    end_date: str
    page_sets: dict[tuple[PageRef, ...], int] = field(default_factory=dict)
    item_count: int = 0


def _normalize_pages(raw_pages: Any) -> tuple[PageRef, ...] | None:
    if not isinstance(raw_pages, list) or not raw_pages:
        return None

    ordered: list[tuple[int, int, PageRef]] = []
    for index, raw_page in enumerate(raw_pages):
        if not isinstance(raw_page, dict):
            return None
        kind = normalize_text(raw_page.get("kind"))
        url = normalize_text(raw_page.get("url"))
        if kind not in PAGE_KINDS or not url:
            return None
        if not url.startswith(("https://", "http://")):
            return None
        raw_order = raw_page.get("order")
        try:
            order = int(raw_order)
        except (TypeError, ValueError):
            order = index
        ordered.append((order, index, PageRef(kind=kind, url=url)))

    ordered.sort(key=lambda entry: (entry[0], entry[1]))
    return tuple(entry[2] for entry in ordered)


def discover_candidates(
    items: list[dict[str, Any]], *, source: str
) -> CandidateDiscovery:
    """Collapse feed items into unique shared flyers and flag page conflicts."""
    groups: dict[str, _Group] = {}
    result = CandidateDiscovery(items_read=len(items))

    for item in items:
        if not isinstance(item, dict):
            continue
        source_key = flyer_source_key(
            source=source,
            external_id=item.get("external_id"),
            title=item.get("title"),
            start_date=item.get("start_date"),
            end_date=item.get("end_date"),
        )
        if source_key is None:
            continue

        start_date = normalize_date(item.get("start_date"))
        end_date = normalize_date(item.get("end_date"))
        assert start_date is not None and end_date is not None
        title = normalize_text(item.get("title"))
        group = groups.get(source_key)
        if group is None:
            group = _Group(
                title=title,
                start_date=start_date,
                end_date=end_date,
            )
            groups[source_key] = group
        group.item_count += 1

        pages = _normalize_pages(item.get("pages"))
        if pages is None:
            continue
        group.page_sets[pages] = group.page_sets.get(pages, 0) + 1

    for source_key, group in groups.items():
        reasons: list[str] = []
        if not group.page_sets:
            reasons.append("no valid pages")
        elif len(group.page_sets) > 1:
            reasons.append("conflicting page sets for the same flyer key")
        if reasons:
            result.skipped.append(
                CandidateIssue(flyer_source_key=source_key, reasons=tuple(reasons))
            )
            continue

        pages = next(iter(group.page_sets))
        result.candidates.append(
            FlyerCandidate(
                flyer_source_key=source_key,
                title=group.title,
                start_date=group.start_date,
                end_date=group.end_date,
                pages=pages,
                item_count=group.item_count,
            )
        )

    return result
