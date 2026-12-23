from __future__ import annotations

import json

import pytest

from flows._transform import parse_hours, transform_feed, transform_items

STORE_ROW_KEYS = {
    "source",
    "source_key",
    "name",
    "code",
    "slug",
    "email",
    "telephone_1",
    "telephone_2",
    "whatsapp",
    "hours_week_opening",
    "hours_week_closing",
    "hours_saturday_opening",
    "hours_saturday_closing",
    "hours_sunday_opening",
    "hours_sunday_closing",
    "hours_holiday_opening",
    "hours_holiday_closing",
}
STORE_LOCATION_ROW_KEYS = {
    "store_source_key",
    "address_line_1",
    "address_line_2",
    "number",
    "district",
    "state_code",
    "city_normalized_name",
    "zip_code",
    "latitude",
    "longitude",
}
STATE_ROW_KEYS = {"code"}
CITY_ROW_KEYS = {"state_code", "name", "normalized_name"}
FLYER_ROW_KEYS = {
    "source",
    "source_key",
    "external_id",
    "title",
    "start_date",
    "end_date",
    "source_feed_key",
}
LINK_ROW_KEYS = {"flyer_source_key", "store_source_key"}


def _all_rows(result):
    return (
        result.states
        + result.cities
        + result.stores
        + result.store_locations
        + result.flyers
        + result.flyer_stores
    )


def test_tenda_shared_flyer_collapses_branches_and_drops_pages(tenda_item):
    items = [
        tenda_item(code="CT62", name="Leme", city="Leme", street="Rua A"),
        tenda_item(code="CT59", name="Matão", city="Matão", street="Rua B"),
    ]

    result = transform_items(items, source="tenda", feed_key="tenda/run-1.jsonl")

    assert result.items_read == 2
    assert result.items_skipped == 0
    assert len(result.stores) == 2
    assert len(result.store_locations) == 2
    assert len(result.states) == 1
    assert len(result.cities) == 2
    assert len(result.flyers) == 1
    assert len(result.flyer_stores) == 2

    flyer = result.flyers[0]
    assert set(flyer) == FLYER_ROW_KEYS
    assert flyer["source_key"] == "id:3850"
    assert flyer["external_id"] == "3850"
    assert flyer["title"] == "Ofertas da Semana"
    assert flyer["start_date"] == "2026-12-21"
    assert flyer["end_date"] == "2026-12-24"
    assert flyer["source_feed_key"] == "tenda/run-1.jsonl"

    stores_by_code = {row["code"]: row for row in result.stores}
    assert set(stores_by_code) == {"CT62", "CT59"}
    leme = stores_by_code["CT62"]
    assert set(leme) == STORE_ROW_KEYS
    assert leme["source_key"] == "code:CT62"
    assert "address_line_1" not in leme
    assert "latitude" not in leme
    assert leme["hours_week_opening"] == "1970-01-01 07:00:00"
    assert leme["hours_week_closing"] == "1970-01-01 22:00:00"
    assert leme["hours_saturday_opening"] == "1970-01-01 07:00:00"
    assert leme["hours_saturday_closing"] == "1970-01-01 22:00:00"
    assert leme["hours_sunday_opening"] == "1970-01-01 08:00:00"
    assert leme["hours_sunday_closing"] == "1970-01-01 18:00:00"
    assert leme["hours_holiday_opening"] == "1970-01-01 08:00:00"
    assert leme["hours_holiday_closing"] == "1970-01-01 18:00:00"

    locations_by_store = {row["store_source_key"]: row for row in result.store_locations}
    assert set(locations_by_store) == {"code:CT62", "code:CT59"}
    leme_location = locations_by_store["code:CT62"]
    assert set(leme_location) == STORE_LOCATION_ROW_KEYS
    assert leme_location["address_line_1"] == "Rua A"
    assert leme_location["address_line_2"] is None
    assert leme_location["number"] == "17"
    assert leme_location["district"] == "Barra Funda"
    assert leme_location["state_code"] == "SP"
    assert leme_location["city_normalized_name"] == "leme"
    assert leme_location["zip_code"] == "13617-260"
    assert leme_location["latitude"] == -22.18395
    assert leme_location["longitude"] == -47.38152

    assert result.states == [{"code": "SP"}]
    assert set(result.states[0]) == STATE_ROW_KEYS
    cities_by_key = {
        (row["state_code"], row["normalized_name"]): row["name"]
        for row in result.cities
    }
    assert cities_by_key == {("SP", "leme"): "Leme", ("SP", "matao"): "Matão"}
    assert all(set(row) == CITY_ROW_KEYS for row in result.cities)

    links = {
        (row["flyer_source_key"], row["store_source_key"])
        for row in result.flyer_stores
    }
    assert links == {("id:3850", "code:CT62"), ("id:3850", "code:CT59")}
    assert all(set(row) == LINK_ROW_KEYS for row in result.flyer_stores)
    assert "pages" not in json.dumps(_all_rows(result))


def test_spani_dates_use_local_date_and_missing_fields_become_none(spani_item):
    items = [
        spani_item(code="25", name="Americana"),
        spani_item(code="34", name="Araras", slug="araras"),
    ]

    result = transform_items(items, source="spani", feed_key="spani/run-2.jsonl")

    assert len(result.stores) == 2
    assert len(result.store_locations) == 2
    assert len(result.states) == 1
    assert len(result.cities) == 2
    assert len(result.flyers) == 1
    assert len(result.flyer_stores) == 2

    flyer = result.flyers[0]
    assert flyer["start_date"] == "2026-12-15"
    assert flyer["end_date"] == "2026-12-24"
    assert flyer["title"] == "São Paulo Interior"
    assert flyer["external_id"] is None
    assert flyer["source_key"].startswith("hash:")
    assert set(flyer) == FLYER_ROW_KEYS

    americanas = {row["source_key"]: row for row in result.stores}["code:25"]
    assert set(americanas) == STORE_ROW_KEYS
    assert americanas["code"] == "25"
    assert americanas["email"] is None
    assert americanas["telephone_2"] is None
    assert americanas["hours_saturday_opening"] is None
    assert americanas["hours_saturday_closing"] is None
    assert americanas["hours_week_opening"] == "1970-01-01 07:00:00"
    assert americanas["hours_week_closing"] == "1970-01-01 22:00:00"
    assert americanas["hours_sunday_opening"] == "1970-01-01 07:00:00"
    assert americanas["hours_sunday_closing"] == "1970-01-01 18:00:00"
    assert americanas["hours_holiday_opening"] == "1970-01-01 07:00:00"
    assert americanas["hours_holiday_closing"] == "1970-01-01 18:00:00"

    locations_by_store = {row["store_source_key"]: row for row in result.store_locations}
    americanas_location = locations_by_store["code:25"]
    assert set(americanas_location) == STORE_LOCATION_ROW_KEYS
    assert (
        americanas_location["address_line_1"]
        == "Av. Nossa Senhora de Fátima 3.252"
    )
    assert americanas_location["address_line_2"] is None
    assert americanas_location["number"] is None
    assert americanas_location["district"] == "Vila Israel"
    assert americanas_location["state_code"] == "SP"
    assert americanas_location["city_normalized_name"] == "americana"
    assert americanas_location["zip_code"] == "13478-540"
    assert americanas_location["latitude"] == -22.7481187
    assert americanas_location["longitude"] == -47.3009061612
    assert "spani.pdf" not in json.dumps(_all_rows(result))
    assert "pages" not in json.dumps(_all_rows(result))


def test_store_key_falls_back_to_slug_then_hash(tenda_item, spani_item):
    slug_item = spani_item(code=None, slug="americana")
    no_slug_item = spani_item(code=None, slug=None, name="Americana")
    result = transform_items(
        [slug_item, no_slug_item], source="spani", feed_key="spani/run-3.jsonl"
    )
    keys = {row["source_key"] for row in result.stores}
    assert "slug:americana" in keys
    assert any(key.startswith("hash:") for key in keys)
    assert len(result.stores) == 2
    assert len(result.store_locations) == 2


def test_tenda_fallback_keys_are_deterministic_without_external_id(tenda_item):
    old_item = tenda_item(flyer_id=None, title=None)
    old_item["store"].pop("code")
    changed_whitespace = json.loads(json.dumps(old_item))
    changed_whitespace["store"]["name"] = "  LEME  "
    changed_whitespace["store"]["address"]["address_line_1"] = "rua joão arrais seródio "

    first = transform_items([old_item], source="tenda", feed_key="tenda/old.jsonl")
    second = transform_items(
        [changed_whitespace], source="tenda", feed_key="tenda/old.jsonl"
    )

    assert first.stores[0]["source_key"].startswith("hash:")
    assert first.flyers[0]["source_key"].startswith("hash:")
    assert first.flyers[0]["external_id"] is None
    assert first.flyers[0]["title"] is None
    assert first.stores[0]["source_key"] == second.stores[0]["source_key"]
    assert first.flyers[0]["source_key"] == second.flyers[0]["source_key"]
    assert (
        first.store_locations[0]["store_source_key"]
        == first.stores[0]["source_key"]
    )


def test_invalid_items_are_skipped_and_duplicates_collapse(tenda_item):
    valid = tenda_item()
    missing_store = tenda_item()
    missing_store["store"] = {}
    bad_start = tenda_item(start_date="not-a-date")
    missing_end = tenda_item(end_date=None)
    bad_end = tenda_item(end_date="")

    result = transform_items(
        [valid, json.loads(json.dumps(valid)), missing_store, bad_start, missing_end, bad_end],
        source="tenda",
        feed_key="tenda/run-4.jsonl",
    )

    assert result.items_read == 6
    assert result.items_skipped == 4
    assert len(result.stores) == 1
    assert len(result.store_locations) == 1
    assert len(result.states) == 1
    assert len(result.cities) == 1
    assert len(result.flyers) == 1
    assert len(result.flyer_stores) == 1
    reasons = {skipped.line: skipped.reasons for skipped in result.skipped}
    assert reasons[3] == ["missing store identity"]
    assert reasons[4] == ["missing or invalid start_date"]
    assert reasons[5] == ["missing or invalid end_date"]
    assert reasons[6] == ["missing or invalid end_date"]


def test_types_are_normalized(tenda_item):
    item = tenda_item()
    store = item["store"]
    store["name"] = "  Leme  "
    store["email"] = "   "
    store["is_closed"] = "false"
    store["has_delivery"] = "true"
    store["has_pickup"] = "maybe"
    address = store["address"]
    address["state"] = "sp"
    address["latitude"] = " -22.5 "
    address["longitude"] = "not-a-number"
    address["number"] = 17

    result = transform_items([item], source="tenda", feed_key="tenda/run-5.jsonl")

    row = result.stores[0]
    assert row["name"] == "Leme"
    assert row["email"] is None
    assert "is_closed" not in row
    assert "has_delivery" not in row
    assert "has_pickup" not in row

    location = result.store_locations[0]
    assert location["state_code"] == "SP"
    assert location["latitude"] == -22.5
    assert location["longitude"] is None
    assert location["number"] == "17"


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("07:00-22:00", ("1970-01-01 07:00:00", "1970-01-01 22:00:00")),
        ("07:00 - 22:00", ("1970-01-01 07:00:00", "1970-01-01 22:00:00")),
        (" 7:00 - 8:05 ", ("1970-01-01 07:00:00", "1970-01-01 08:05:00")),
        ("10:00\u201320:00", ("1970-01-01 10:00:00", "1970-01-01 20:00:00")),
        ("22:00-07:00", ("1970-01-01 22:00:00", "1970-01-01 07:00:00")),
        ("", (None, None)),
        (None, (None, None)),
        ("Fechado", (None, None)),
        ("07:00", (None, None)),
        ("07:00-22:00, 23:00-23:30", (None, None)),
        ("24:00-22:00", (None, None)),
        ("07:60-22:00", (None, None)),
    ],
)
def test_parse_hours_splits_single_ranges(value, expected):
    assert parse_hours(value) == expected


def test_invalid_hours_become_null_without_skipping_item(tenda_item):
    item = tenda_item()
    item["store"]["hours_week"] = "07:00-22:00, 23:00-23:30"
    item["store"]["hours_sunday"] = "Fechado"

    result = transform_items([item], source="tenda", feed_key="tenda/run-8.jsonl")

    assert result.items_skipped == 0
    row = result.stores[0]
    assert row["hours_week_opening"] is None
    assert row["hours_week_closing"] is None
    assert row["hours_sunday_opening"] is None
    assert row["hours_sunday_closing"] is None
    assert row["hours_saturday_opening"] == "1970-01-01 07:00:00"
    assert row["hours_saturday_closing"] == "1970-01-01 22:00:00"


def test_cities_deduplicate_across_accent_and_case_variants(tenda_item):
    items = [
        tenda_item(code="CT62", city="São Paulo"),
        tenda_item(code="CT59", city="sao paulo"),
    ]

    result = transform_items(items, source="tenda", feed_key="tenda/run-6.jsonl")

    assert len(result.store_locations) == 2
    assert {row["city_normalized_name"] for row in result.store_locations} == {
        "sao paulo"
    }
    assert result.cities == [
        {"state_code": "SP", "name": "São Paulo", "normalized_name": "sao paulo"}
    ]


def test_store_without_address_still_gets_empty_location(tenda_item):
    item = tenda_item()
    item["store"].pop("address")

    result = transform_items([item], source="tenda", feed_key="tenda/run-7.jsonl")

    assert len(result.stores) == 1
    assert len(result.store_locations) == 1
    location = result.store_locations[0]
    assert set(location) == STORE_LOCATION_ROW_KEYS
    assert location["store_source_key"] == "code:CT62"
    assert all(
        value is None
        for key, value in location.items()
        if key != "store_source_key"
    )
    assert result.states == []
    assert result.cities == []


def test_transform_feed_reads_jsonl_and_rejects_malformed_line(tmp_path, tenda_item):
    feed = tmp_path / "feed.jsonl"
    feed.write_text(
        json.dumps(tenda_item()) + "\n\n" + json.dumps(tenda_item(code="CT59")) + "\n",
        encoding="utf-8",
    )
    result = transform_feed(feed, source="tenda", feed_key="tenda/feed.jsonl")
    assert result.items_read == 2
    assert len(result.stores) == 2
    assert len(result.store_locations) == 2
    assert len(result.flyers) == 1

    broken = tmp_path / "broken.jsonl"
    broken.write_text("{not json\n", encoding="utf-8")
    with pytest.raises(ValueError, match="Malformed JSON on line 1"):
        transform_feed(broken, source="tenda", feed_key="tenda/broken.jsonl")
