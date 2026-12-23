from __future__ import annotations

import copy
from datetime import UTC, datetime

import pytest

from flows._supabase import parse_credentials, upsert_transformed
from flows._transform import TransformResult, transform_items


class FakeResponse:
    def __init__(self, data):
        self.data = data


class FakeRequestBuilder:
    def __init__(self, client, table, rows, on_conflict):
        self.client = client
        self.table = table
        self.rows = rows
        self.on_conflict = on_conflict
        self.returning = None

    def select(self, columns):
        self.returning = columns
        return self

    def execute(self):
        self.client.calls.append(
            {
                "table": self.table,
                "rows": copy.deepcopy(self.rows),
                "on_conflict": self.on_conflict,
                "returning": self.returning,
            }
        )
        if self.table in {"stores", "flyers"}:
            prefix = "store" if self.table == "stores" else "flyer"
            return FakeResponse(
                [
                    {
                        "id": f"{prefix}:{row['source_key']}",
                        "source_key": row["source_key"],
                    }
                    for row in self.rows
                ]
            )
        return FakeResponse([])


class FakeTable:
    def __init__(self, client, name):
        self.client = client
        self.name = name

    def upsert(self, rows, on_conflict=""):
        return FakeRequestBuilder(self.client, self.name, rows, on_conflict)


class FakeClient:
    def __init__(self):
        self.calls = []

    def table(self, name):
        return FakeTable(self, name)


def test_upsert_transformed_orders_calls_and_maps_ids(tenda_item):
    items = [
        tenda_item(code="CT62", name="Leme", street="Rua A"),
        tenda_item(code="CT59", name="Matão", street="Rua B"),
    ]
    result = transform_items(items, source="tenda", feed_key="tenda/run-1.jsonl")
    client = FakeClient()
    seen_at = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)

    counts = upsert_transformed(result, client=client, seen_at=seen_at)

    assert counts == {
        "stores_upserted": 2,
        "flyers_upserted": 1,
        "flyer_stores_upserted": 2,
    }
    assert [call["table"] for call in client.calls] == [
        "stores",
        "flyers",
        "flyer_stores",
    ]

    stores_call, flyers_call, links_call = client.calls
    assert stores_call["on_conflict"] == "source,source_key"
    assert stores_call["returning"] == "id,source_key"
    assert {row["source_key"] for row in stores_call["rows"]} == {
        "code:CT62",
        "code:CT59",
    }
    for row in stores_call["rows"]:
        assert row["last_seen_at"] == "2026-12-23T10:00:00+00:00"
        assert "first_seen_at" not in row
        assert "id" not in row
        assert "pages" not in row

    assert flyers_call["on_conflict"] == "source,source_key"
    assert flyers_call["returning"] == "id,source_key"
    flyer_row = flyers_call["rows"][0]
    assert flyer_row["source_key"] == "id:3850"
    assert flyer_row["source_feed_key"] == "tenda/run-1.jsonl"
    assert flyer_row["last_seen_at"] == "2026-12-23T10:00:00+00:00"
    assert "first_seen_at" not in flyer_row
    assert "pages" not in flyer_row

    assert links_call["on_conflict"] == "flyer_id,store_id"
    assert links_call["returning"] is None
    assert {
        (row["flyer_id"], row["store_id"]) for row in links_call["rows"]
    } == {
        ("flyer:id:3850", "store:code:CT62"),
        ("flyer:id:3850", "store:code:CT59"),
    }
    for row in links_call["rows"]:
        assert set(row) == {"flyer_id", "store_id", "last_seen_at"}
        assert row["last_seen_at"] == "2026-12-23T10:00:00+00:00"


def test_upsert_transformed_chunks_rows_and_keeps_id_mapping(tenda_item, monkeypatch):
    monkeypatch.setattr("flows._supabase.UPSERT_CHUNK_SIZE", 1)
    items = [
        tenda_item(code="CT62", name="Leme", street="Rua A"),
        tenda_item(code="CT59", name="Matão", street="Rua B"),
    ]
    result = transform_items(items, source="tenda", feed_key="tenda/run-1.jsonl")
    client = FakeClient()

    counts = upsert_transformed(result, client=client, seen_at="2026-12-23T10:00:00+00:00")

    assert counts == {
        "stores_upserted": 2,
        "flyers_upserted": 1,
        "flyer_stores_upserted": 2,
    }
    assert [call["table"] for call in client.calls] == [
        "stores",
        "stores",
        "flyers",
        "flyer_stores",
        "flyer_stores",
    ]
    link_rows = [
        row for call in client.calls if call["table"] == "flyer_stores" for row in call["rows"]
    ]
    assert {row["store_id"] for row in link_rows} == {
        "store:code:CT62",
        "store:code:CT59",
    }


def test_upsert_transformed_empty_result_does_not_create_client():
    counts = upsert_transformed(TransformResult(), client=None)
    assert counts == {
        "stores_upserted": 0,
        "flyers_upserted": 0,
        "flyer_stores_upserted": 0,
    }


def test_parse_credentials():
    assert parse_credentials(
        {"url": " https://abc.supabase.co/ ", "secret_key": " secret "}
    ) == ("https://abc.supabase.co", "secret")
    assert parse_credentials(
        {"url": "https://abc.supabase.co", "service_role_key": "k"}
    ) == ("https://abc.supabase.co", "k")
    assert parse_credentials(
        {"SUPABASE_URL": "https://abc.supabase.co", "key": "k"}
    ) == ("https://abc.supabase.co", "k")
    assert parse_credentials(
        {"url": "https://abc.supabase.co", "SUPABASE_SERVICE_ROLE_KEY": "k2"}
    ) == ("https://abc.supabase.co", "k2")


@pytest.mark.parametrize(
    ("value", "error"),
    [
        ("not-a-dict", TypeError),
        ({"secret_key": "secret"}, ValueError),
        ({"url": "https://abc.supabase.co"}, ValueError),
        ({"url": " ", "secret_key": "secret"}, ValueError),
    ],
)
def test_parse_credentials_rejects_invalid_values(value, error):
    with pytest.raises(error):
        parse_credentials(value)
