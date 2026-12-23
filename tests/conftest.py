from __future__ import annotations

from typing import Any

import pytest


def make_tenda_item(
    *,
    code: str = "CT62",
    name: str = "Leme",
    city: str = "Leme",
    street: str = "Rua João Arrais Seródio",
    flyer_id: str | None = "3850",
    title: str | None = "Ofertas da Semana",
    start_date: str | None = "2026-12-21",
    end_date: str | None = "2026-12-24",
) -> dict[str, Any]:
    item: dict[str, Any] = {
        "start_date": start_date,
        "end_date": end_date,
        "title": title,
        "pages": [
            {"order": 0, "kind": "image", "url": "https://cdn.example/tenda-page-1.jpg"},
            {"order": 1, "kind": "image", "url": "https://cdn.example/tenda-page-2.jpg"},
        ],
        "store": {
            "name": name,
            "code": code,
            "email": "tenda@tenda.com.br",
            "whatsapp": "+55 (19) 91000-5615",
            "telephone_1": "(19) 2932-0104",
            "telephone_2": "(19) 99810-2428",
            "hours_week": "07:00-22:00",
            "hours_saturday": "07:00-22:00",
            "hours_sunday": "08:00-18:00",
            "hours_holiday": "08:00-18:00",
            "is_closed": False,
            "has_delivery": True,
            "has_pickup": True,
            "address": {
                "city": city,
                "state": "SP",
                "address_line_1": street,
                "address_line_2": "",
                "number": "17",
                "district": "Barra Funda",
                "zip_code": "13617-260",
                "latitude": -22.18395,
                "longitude": -47.38152,
            },
        },
    }
    if flyer_id is not None:
        item["external_id"] = flyer_id
    return item


def make_spani_item(
    *,
    code: str | None = "25",
    slug: str | None = "americana",
    name: str = "Americana",
    title: str | None = "São Paulo Interior",
    start_date: str | None = "2026-12-15T00:00-03:00",
    end_date: str | None = "2026-12-24T23:59-03:00",
) -> dict[str, Any]:
    store: dict[str, Any] = {
        "name": name,
        "slug": slug,
        "telephone_1": "(19) 3020-0290",
        "whatsapp": "https://s.kaply.io/ksed",
        "hours_week": "07:00 - 22:00",
        "hours_sunday": "07:00 - 18:00",
        "hours_holiday": "07:00 - 18:00",
        "address": {
            "city": name,
            "state": "SP",
            "address_line_1": "Av. Nossa Senhora de Fátima 3.252",
            "district": "Vila Israel",
            "zip_code": "13478-540",
            "latitude": -22.7481187,
            "longitude": -47.3009061612,
        },
    }
    if code is not None:
        store["code"] = code
    return {
        "start_date": start_date,
        "end_date": end_date,
        "title": title,
        "pages": [
            {"order": 0, "kind": "image", "url": "https://cdn.example/spani-cover.jpg"},
            {"order": 1, "kind": "pdf", "url": "https://cdn.example/spani.pdf"},
        ],
        "store": store,
    }


@pytest.fixture
def tenda_item():
    return make_tenda_item


@pytest.fixture
def spani_item():
    return make_spani_item
