from __future__ import annotations

import json
from typing import Any

import httpx

from flows._extraction import (
    NormalizedOffer,
    NormalizedPrice,
    PageExtraction,
    PageExtractionOutcome,
)
from flows._extraction_store import (
    AppliedPage,
    SupabaseExtractionStore,
    build_apply_payload,
)
from flows._supabase import SupabaseRestClient

BASE_URL = "https://abc.supabase.co"
SECRET_KEY = "sb_secret_test_key"


class _Extractor:
    provider = "ollama"
    model = "mimo-v2.6-flash:cloud"
    prompt_version = "1"
    schema_version = "1"

    @property
    def extractor_version(self) -> str:
        return "ollama:mimo-v2.6-flash:cloud:prompt-1:schema-1"


def _offer() -> NormalizedOffer:
    return NormalizedOffer(
        title="Arroz 5kg",
        brand="Marca",
        size_text="Pacote 5kg",
        package_quantity=5.0,
        package_unit="kg",
        validity_text="Só nesta segunda 14.12",
        conditions="Limite de 5 unidades",
        evidence_text="Arroz 5kg",
        prices=(
            NormalizedPrice(
                label="No Cartão Tenda",
                kind="card",
                amount_cents=1649,
                currency="BRL",
                basis="each",
                conditions=None,
                raw_text="16,49",
            ),
            NormalizedPrice(
                label="Preço",
                kind="regular",
                amount_cents=1749,
                currency="BRL",
                basis="each",
                conditions=None,
                raw_text="17,49",
            ),
        ),
    )


def test_build_apply_payload_maps_posts_and_every_price():
    extraction = PageExtraction(offers=(_offer(),), warnings=("ignored badge",))
    page = AppliedPage(
        page_number=2,
        page_hash="a" * 64,
        extraction=extraction,
    )

    payload = build_apply_payload(
        flyer_id="flyer-1",
        content_hash="b" * 64,
        page_hashes=["b" * 64],
        pages=[page],
        extractor=_Extractor(),
    )

    assert payload["flyer_id"] == "flyer-1"
    assert payload["model"] == "mimo-v2.6-flash:cloud"
    assert payload["expected_posts"] == 1
    assert payload["expected_prices"] == 2
    post = payload["posts"][0]
    assert post["page_number"] == 2
    assert post["page_hash"] == "a" * 64
    assert post["package_quantity"] == 5.0
    assert post["validity_text"] == "Só nesta segunda 14.12"
    assert [price["amount_cents"] for price in post["prices"]] == [1649, 1749]
    assert post["prices"][0]["label"] == "No Cartão Tenda"
    assert "warnings" not in post


def test_store_reads_resolves_cache_and_applies_through_postgrest():
    requests: list[dict[str, Any]] = []
    cached_result = PageExtraction(offers=(_offer(),)).to_result()

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content) if request.content else None
        requests.append(
            {
                "method": request.method,
                "path": request.url.path,
                "params": dict(request.url.params),
                "body": body,
            }
        )
        if request.url.path.endswith("/flyers"):
            return httpx.Response(
                200,
                json=[
                    {
                        "id": "flyer-1",
                        "source_key": "id:3850",
                        "end_date": "2026-12-24",
                    }
                ],
            )
        if request.url.path.endswith("/flyer_extractions"):
            return httpx.Response(
                200,
                json=[
                    {
                        "flyer_id": "flyer-1",
                        "extractor_version": "v-old",
                        "content_hash": "old",
                    }
                ],
            )
        if request.url.path.endswith("/ai_page_extractions") and request.method == "GET":
            return httpx.Response(
                200,
                json=[{"page_hash": "p" * 64, "result": cached_result}],
            )
        if request.url.path.endswith("/ai_page_extractions"):
            return httpx.Response(201)
        if request.url.path.endswith("/rpc/apply_flyer_extraction"):
            return httpx.Response(200, json={"posts": 1, "prices": 2})
        raise AssertionError(request.url)

    http_client = httpx.Client(transport=httpx.MockTransport(handler))
    client = SupabaseRestClient(BASE_URL, SECRET_KEY, http_client=http_client)
    store = SupabaseExtractionStore(client)
    extractor = _Extractor()

    flyers = store.resolve_flyers("tenda", ["id:3850"])
    applied = store.get_applied(["flyer-1"])
    cached = store.get_cached_pages(["p" * 64], extractor.extractor_version)
    outcome = PageExtractionOutcome(
        extraction=PageExtraction(offers=(_offer(),)),
        raw_response={"message": {"content": "{}"}},
        usage={"eval_count": 10},
        attempts=1,
    )
    store.save_cached_page("p" * 64, outcome, extractor)
    counts = store.apply_flyer({"flyer_id": "flyer-1"})

    assert flyers["id:3850"].id == "flyer-1"
    assert flyers["id:3850"].end_date == "2026-12-24"
    assert applied["flyer-1"].extractor_version == "v-old"
    assert cached["p" * 64].offers[0].title == "Arroz 5kg"
    assert counts == {"posts": 1, "prices": 2}

    assert [request["method"] for request in requests] == [
        "GET",
        "GET",
        "GET",
        "POST",
        "POST",
    ]
    flyer_request = requests[0]
    assert flyer_request["params"]["source"] == "eq.tenda"
    assert flyer_request["params"]["source_key"] == "in.(id:3850)"
    cache_request = requests[2]
    assert cache_request["params"]["extractor_version"] == (
        "eq.ollama:mimo-v2.6-flash:cloud:prompt-1:schema-1"
    )
    save_request = requests[3]
    assert save_request["params"]["on_conflict"] == "page_hash,extractor_version"
    saved_row = save_request["body"][0]
    assert saved_row["page_hash"] == "p" * 64
    assert saved_row["result"]["offers"][0]["title"] == "Arroz 5kg"
    assert saved_row["usage"] == {"eval_count": 10}
    rpc_request = requests[4]
    assert rpc_request["body"] == {"p_payload": {"flyer_id": "flyer-1"}}
