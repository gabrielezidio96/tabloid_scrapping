from __future__ import annotations

import json
from datetime import UTC, datetime

import httpx
import pytest

from flows._supabase import (
    SupabaseRestClient,
    SupabaseRestError,
    build_auth_headers,
    parse_credentials,
    upsert_transformed,
)
from flows._transform import TransformResult, transform_items

BASE_URL = "https://abc.supabase.co"
SECRET_KEY = "sb_secret_test_key"


def _make_client(handler, *, key: str = SECRET_KEY) -> SupabaseRestClient:
    http_client = httpx.Client(transport=httpx.MockTransport(handler))
    return SupabaseRestClient(BASE_URL, key, http_client=http_client)


def _recording_handler(calls: list[dict]):
    def handler(request: httpx.Request) -> httpx.Response:
        rows = json.loads(request.content)
        table = request.url.path.removeprefix("/rest/v1/")
        calls.append(
            {
                "table": table,
                "on_conflict": request.url.params.get("on_conflict"),
                "select": request.url.params.get("select"),
                "headers": dict(request.headers),
                "rows": rows,
            }
        )
        if table in {"stores", "flyers"}:
            prefix = "store" if table == "stores" else "flyer"
            return httpx.Response(
                201,
                json=[
                    {
                        "id": f"{prefix}:{row['source_key']}",
                        "source_key": row["source_key"],
                    }
                    for row in rows
                ],
            )
        return httpx.Response(201)

    return handler


def test_upsert_transformed_posts_rows_and_maps_ids(tenda_item):
    items = [
        tenda_item(code="CT62", name="Leme", street="Rua A"),
        tenda_item(code="CT59", name="Matão", street="Rua B"),
    ]
    result = transform_items(items, source="tenda", feed_key="tenda/run-1.jsonl")
    calls: list[dict] = []
    client = _make_client(_recording_handler(calls))
    seen_at = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)

    counts = upsert_transformed(result, client=client, seen_at=seen_at)

    assert counts == {
        "stores_upserted": 2,
        "flyers_upserted": 1,
        "flyer_stores_upserted": 2,
    }
    assert [call["table"] for call in calls] == [
        "stores",
        "flyers",
        "flyer_stores",
    ]

    stores_call, flyers_call, links_call = calls
    assert stores_call["on_conflict"] == "source,source_key"
    assert stores_call["select"] == "id,source_key"
    assert stores_call["headers"]["apikey"] == SECRET_KEY
    assert "authorization" not in stores_call["headers"]
    assert (
        stores_call["headers"]["prefer"]
        == "resolution=merge-duplicates,return=representation"
    )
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
    assert flyers_call["select"] == "id,source_key"
    assert (
        flyers_call["headers"]["prefer"]
        == "resolution=merge-duplicates,return=representation"
    )
    flyer_row = flyers_call["rows"][0]
    assert flyer_row["source_key"] == "id:3850"
    assert flyer_row["source_feed_key"] == "tenda/run-1.jsonl"
    assert flyer_row["last_seen_at"] == "2026-12-23T10:00:00+00:00"
    assert "first_seen_at" not in flyer_row
    assert "pages" not in flyer_row

    assert links_call["on_conflict"] == "flyer_id,store_id"
    assert links_call["select"] is None
    assert (
        links_call["headers"]["prefer"]
        == "resolution=merge-duplicates,return=minimal"
    )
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
    calls: list[dict] = []
    client = _make_client(_recording_handler(calls))

    counts = upsert_transformed(result, client=client, seen_at="2026-12-23T10:00:00+00:00")

    assert counts == {
        "stores_upserted": 2,
        "flyers_upserted": 1,
        "flyer_stores_upserted": 2,
    }
    assert [call["table"] for call in calls] == [
        "stores",
        "stores",
        "flyers",
        "flyer_stores",
        "flyer_stores",
    ]
    link_rows = [row for call in calls if call["table"] == "flyer_stores" for row in call["rows"]]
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


def test_upsert_transformed_raises_on_http_error(tenda_item):
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(400, text='{"message":"column does not exist"}')

    client = _make_client(handler)
    result = transform_items(
        [tenda_item()], source="tenda", feed_key="tenda/run-1.jsonl"
    )

    with pytest.raises(SupabaseRestError, match="HTTP 400") as excinfo:
        upsert_transformed(result, client=client, seen_at="2026-12-23T10:00:00+00:00")
    assert "column does not exist" in str(excinfo.value)


def test_upsert_transformed_raises_when_ids_are_missing(tenda_item):
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(201, json=[])

    client = _make_client(handler)
    result = transform_items(
        [tenda_item()], source="tenda", feed_key="tenda/run-1.jsonl"
    )

    with pytest.raises(SupabaseRestError, match="did not return ids"):
        upsert_transformed(result, client=client, seen_at="2026-12-23T10:00:00+00:00")


def test_auth_headers_for_secret_key_and_legacy_jwt():
    new_headers = build_auth_headers("sb_secret_abc")
    assert new_headers["apikey"] == "sb_secret_abc"
    assert "Authorization" not in new_headers

    legacy_headers = build_auth_headers("eyJhbGciOiJIUzI1NiJ9.payload.signature")
    assert legacy_headers["apikey"] == "eyJhbGciOiJIUzI1NiJ9.payload.signature"
    assert (
        legacy_headers["Authorization"]
        == "Bearer eyJhbGciOiJIUzI1NiJ9.payload.signature"
    )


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
