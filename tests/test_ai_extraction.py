from __future__ import annotations

import base64
import json

import httpx
import pytest

from flows._ai import (
    AIConfigurationError,
    AIRequestError,
    ChatCompletion,
    OllamaCloudClient,
    parse_ollama_secret,
    resolve_model,
)
from flows._extraction import (
    ExtractionError,
    ModelPageExtractor,
    PageExtraction,
    build_user_prompt,
    extractor_version_for,
    parse_model_response,
    parse_package,
    parse_price_cents,
)
from flows._media import RenderedPage


def _page() -> RenderedPage:
    return RenderedPage(
        kind="image",
        source_url="https://cdn.example/page.jpg",
        page_in_source=1,
        width=10,
        height=20,
        image_bytes=b"jpeg-bytes",
        content_hash="a" * 64,
    )


def _completion(content: str) -> ChatCompletion:
    return ChatCompletion(
        content=content,
        raw_response={"message": {"content": content}},
        usage={"eval_count": 10},
    )


class FakeVisionClient:
    def __init__(self, responses: list[str]) -> None:
        self.responses = list(responses)
        self.calls: list[dict] = []

    def chat_json(self, **kwargs) -> ChatCompletion:
        self.calls.append(kwargs)
        return _completion(self.responses.pop(0))


def test_parse_price_cents_accepts_brazilian_formats():
    assert parse_price_cents("16,49") == 1649
    assert parse_price_cents("R$ 1.234,56") == 123456
    assert parse_price_cents("4,5") == 450
    assert parse_price_cents("16.49") == 1649
    assert parse_price_cents("1.234") == 123400


@pytest.mark.parametrize(
    "value",
    ["", "grátis", "16,499", "1.23,45", "-10,00", "0,00", "R$", "12.34.56"],
)
def test_parse_price_cents_rejects_invalid_values(value):
    with pytest.raises(ValueError):
        parse_price_cents(value)


def test_parse_package_extracts_only_clear_trailing_units():
    assert parse_package("Pacote 5kg", "Arroz") == (5.0, "kg")
    assert parse_package("Lata 350ml", "Cerveja") == (350.0, "ml")
    assert parse_package("Bandeja 20 un", "Ovos") == (20.0, "un")
    assert parse_package(None, "Café 500g") == (500.0, "g")
    assert parse_package("Pacote 12x 30m", "Papel") == (None, None)
    assert parse_package("Unidade", "Produto") == (None, None)


def test_parse_model_response_preserves_every_price_and_package():
    content = json.dumps(
        {
            "offers": [
                {
                    "title": "Arroz Tipo 1 São Lucas Pacote 5kg",
                    "brand": "São Lucas",
                    "size_text": "Pacote 5kg",
                    "validity_text": None,
                    "conditions": "Limite de 5 unidades por CPF",
                    "evidence_text": "Arroz Tipo 1 São Lucas Pacote 5kg",
                    "prices": [
                        {
                            "label": "No Cartão Tenda",
                            "kind": "card",
                            "price_text": "16,49",
                            "basis": "each",
                            "conditions": None,
                        },
                        {
                            "label": "Cadastrado no App",
                            "kind": "app",
                            "price_text": "16,99",
                            "basis": "each",
                            "conditions": None,
                        },
                        {
                            "label": "Preço",
                            "kind": "regular",
                            "price_text": "R$ 17,49",
                            "basis": "each",
                            "conditions": None,
                        },
                    ],
                }
            ]
        }
    )

    extraction = parse_model_response(content)

    assert len(extraction.offers) == 1
    offer = extraction.offers[0]
    assert offer.title == "Arroz Tipo 1 São Lucas Pacote 5kg"
    assert offer.brand == "São Lucas"
    assert offer.package_quantity == 5.0
    assert offer.package_unit == "kg"
    assert offer.evidence_text == "Arroz Tipo 1 São Lucas Pacote 5kg"
    assert [(price.label, price.kind, price.amount_cents) for price in offer.prices] == [
        ("No Cartão Tenda", "card", 1649),
        ("Cadastrado no App", "app", 1699),
        ("Preço", "regular", 1749),
    ]
    assert PageExtraction.from_result(extraction.to_result()) == extraction


def test_parse_model_response_skips_bad_prices_and_offers_without_valid_prices():
    content = json.dumps(
        {
            "offers": [
                {
                    "title": "Café",
                    "prices": [
                        {
                            "label": "Preço",
                            "kind": "regular",
                            "price_text": "18,89",
                            "basis": "each",
                        },
                        {
                            "label": "Preço",
                            "kind": "regular",
                            "price_text": "ilegível",
                            "basis": "each",
                        },
                    ],
                },
                {"title": "Sem preço", "prices": []},
            ]
        }
    )

    extraction = parse_model_response(content)

    assert [offer.title for offer in extraction.offers] == ["Café"]
    assert extraction.offers[0].prices[0].amount_cents == 1889
    assert len(extraction.warnings) == 2
    assert "cannot parse" in extraction.warnings[0]
    assert "no valid prices" in extraction.warnings[1]


def test_parse_model_response_rejects_invalid_structure_and_strips_fences():
    with pytest.raises(ValueError):
        parse_model_response("not json")
    with pytest.raises(ValueError):
        parse_model_response('{"items": []}')

    extraction = parse_model_response('```json\n{"offers": []}\n```')
    assert extraction.offers == ()


def test_model_page_extractor_retries_invalid_json_then_returns_usage():
    fake = FakeVisionClient(
        [
            "not-json",
            json.dumps(
                {
                    "offers": [
                        {
                            "title": "Produto",
                            "prices": [
                                {
                                    "label": "Preço",
                                    "kind": "regular",
                                    "price_text": "10,00",
                                    "basis": "each",
                                }
                            ],
                        }
                    ]
                }
            ),
        ]
    )
    extractor = ModelPageExtractor(fake, model="mimo-v2.6-flash:cloud")

    outcome = extractor.extract(_page())

    assert outcome.attempts == 2
    assert outcome.usage == {"eval_count": 10}
    assert outcome.extraction.offers[0].prices[0].amount_cents == 1000
    assert len(fake.calls) == 2
    assert fake.calls[0]["model"] == "mimo-v2.6-flash:cloud"
    assert fake.calls[0]["image_bytes"] == b"jpeg-bytes"
    assert fake.calls[0]["json_schema"]["required"] == ["offers"]
    assert "JSON Schema" in fake.calls[0]["user_prompt"]
    assert build_user_prompt() == fake.calls[0]["user_prompt"]


def test_model_page_extractor_fails_after_parse_attempts():
    extractor = ModelPageExtractor(
        FakeVisionClient(["bad", "still bad"]),
        model="model-a",
        max_parse_attempts=2,
    )
    with pytest.raises(ExtractionError, match="after 2 attempts"):
        extractor.extract(_page())


def test_extractor_version_includes_provider_model_prompt_and_schema():
    extractor = ModelPageExtractor(
        FakeVisionClient([]),
        model="model-v2",
        prompt_version="p2",
        schema_version="s3",
    )
    assert extractor.extractor_version == "ollama:model-v2:prompt-p2:schema-s3"
    assert extractor.extractor_version == extractor_version_for(
        provider="ollama", model="model-v2", prompt_version="p2", schema_version="s3"
    )


def test_resolve_model_precedence(monkeypatch):
    monkeypatch.setenv("TABLOID_AI_MODEL", "env-model")
    monkeypatch.setattr(
        "flows._ai.Variable.get",
        lambda name, default=None: "variable-model",
    )
    assert resolve_model("explicit-model") == "explicit-model"
    assert resolve_model(None) == "variable-model"


def test_resolve_model_falls_back_to_env_then_default(monkeypatch):
    monkeypatch.setattr("flows._ai.Variable.get", lambda name, default=None: None)
    monkeypatch.setenv("TABLOID_AI_MODEL", "env-model")
    assert resolve_model(None) == "env-model"

    monkeypatch.delenv("TABLOID_AI_MODEL")
    assert resolve_model(None) == "mimo-v2.6-flash:cloud"


def test_parse_ollama_secret_accepts_aliases_and_base_url():
    assert parse_ollama_secret({"api_key": "k"}) == ("k", "https://ollama.com")
    assert parse_ollama_secret(
        {"OLLAMA_API_KEY": "k2", "base_url": "https://example.test/"}
    ) == ("k2", "https://example.test")
    with pytest.raises(AIConfigurationError):
        parse_ollama_secret("not-an-object")
    with pytest.raises(AIConfigurationError):
        parse_ollama_secret({"api_key": ""})
    with pytest.raises(AIConfigurationError):
        parse_ollama_secret({"api_key": "k", "base_url": "ftp://bad"})


def test_ollama_client_posts_image_and_json_schema():
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(
            200,
            json={
                "message": {"content": '{"offers": []}'},
                "eval_count": 42,
            },
        )

    http_client = httpx.Client(transport=httpx.MockTransport(handler))
    with OllamaCloudClient(
        api_key="secret-key",
        base_url="https://ollama.com",
        http_client=http_client,
        retry_delay_seconds=0,
    ) as client:
        completion = client.chat_json(
            model="mimo-v2.6-flash:cloud",
            system_prompt="system",
            user_prompt="user",
            image_bytes=b"image",
            json_schema={"type": "object"},
        )

    assert completion.content == '{"offers": []}'
    assert completion.usage == {"eval_count": 42}
    assert len(requests) == 1
    request = requests[0]
    assert str(request.url) == "https://ollama.com/api/chat"
    assert request.headers["authorization"] == "Bearer secret-key"
    payload = json.loads(request.content)
    assert payload["model"] == "mimo-v2.6-flash:cloud"
    assert payload["stream"] is False
    assert payload["format"] == {"type": "object"}
    assert payload["messages"][1]["images"] == [
        base64.b64encode(b"image").decode("ascii")
    ]


def test_ollama_client_retries_transient_errors_and_does_not_retry_auth():
    attempts = 0
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(503, text="busy")
        return httpx.Response(200, json={"message": {"content": "{}"}})

    http_client = httpx.Client(transport=httpx.MockTransport(handler))
    with OllamaCloudClient(
        api_key="k",
        http_client=http_client,
        retry_delay_seconds=0.25,
        sleep=sleeps.append,
    ) as client:
        completion = client.chat_json(
            model="m",
            system_prompt="s",
            user_prompt="u",
            image_bytes=b"i",
            json_schema={},
        )

    assert completion.content == "{}"
    assert attempts == 2
    assert sleeps == [0.25]

    def unauthorized(request: httpx.Request) -> httpx.Response:
        return httpx.Response(401, text="bad key")

    with (
        OllamaCloudClient(
            api_key="k",
            http_client=httpx.Client(transport=httpx.MockTransport(unauthorized)),
            retry_delay_seconds=0,
        ) as client,
        pytest.raises(AIRequestError, match="credentials") as excinfo,
    ):
        client.chat_json(
            model="m",
            system_prompt="s",
            user_prompt="u",
            image_bytes=b"i",
            json_schema={},
        )
    assert excinfo.value.retryable is False
    assert "bad key" not in str(excinfo.value)
