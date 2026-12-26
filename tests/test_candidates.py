from __future__ import annotations

from flows._candidates import PageRef, discover_candidates


def test_shared_flyer_across_branches_is_one_candidate(tenda_item):
    discovery = discover_candidates(
        [
            tenda_item(code="CT62", name="Leme"),
            tenda_item(code="CT59", name="Matão"),
        ],
        source="tenda",
    )

    assert discovery.items_read == 2
    assert discovery.skipped == []
    assert len(discovery.candidates) == 1
    candidate = discovery.candidates[0]
    assert candidate.flyer_source_key == "id:3850"
    assert candidate.item_count == 2
    assert candidate.pages == (
        PageRef(kind="image", url="https://cdn.example/tenda-page-1.jpg"),
        PageRef(kind="image", url="https://cdn.example/tenda-page-2.jpg"),
    )


def test_pages_are_sorted_by_feed_order(tenda_item):
    first = tenda_item(code="CT62")
    second = tenda_item(code="CT59")
    first["pages"] = list(reversed(first["pages"]))

    discovery = discover_candidates([first, second], source="tenda")

    assert len(discovery.candidates) == 1
    assert [page.url for page in discovery.candidates[0].pages] == [
        "https://cdn.example/tenda-page-1.jpg",
        "https://cdn.example/tenda-page-2.jpg",
    ]


def test_conflicting_page_sets_for_same_key_are_flagged(tenda_item):
    first = tenda_item(code="CT62")
    second = tenda_item(code="CT59")
    second["pages"][0]["url"] = "https://cdn.example/different-first-page.jpg"

    discovery = discover_candidates([first, second], source="tenda")

    assert discovery.candidates == []
    assert len(discovery.skipped) == 1
    assert "conflicting page sets" in discovery.skipped[0].reasons[0]


def test_flyer_without_pages_is_skipped(tenda_item):
    item = tenda_item()
    item["pages"] = []

    discovery = discover_candidates([item], source="tenda")

    assert discovery.candidates == []
    assert discovery.skipped[0].reasons == ("no valid pages",)


def test_invalid_dates_do_not_create_candidates(tenda_item):
    discovery = discover_candidates(
        [tenda_item(start_date="not-a-date")],
        source="tenda",
    )
    assert discovery.candidates == []
    assert discovery.skipped == []
