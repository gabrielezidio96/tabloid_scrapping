"""Spani Atacadista flyer spider migrated from tabloid-scrapping-old."""

import json
from typing import ClassVar

import scrapy
from scrapy.loader import ItemLoader

from tabloid_scraping.items import (
    PAGE_KIND_IMAGE,
    PAGE_KIND_PDF,
    AddressItem,
    StoreItem,
    TabloidItem,
)

STATE_ABBREVIATIONS: dict[str, str] = {
    "Acre": "AC",
    "Alagoas": "AL",
    "Amapá": "AP",
    "Amazonas": "AM",
    "Bahia": "BA",
    "Ceará": "CE",
    "Distrito Federal": "DF",
    "Espírito Santo": "ES",
    "Goiás": "GO",
    "Maranhão": "MA",
    "Mato Grosso": "MT",
    "Mato Grosso do Sul": "MS",
    "Minas Gerais": "MG",
    "Pará": "PA",
    "Paraíba": "PB",
    "Paraná": "PR",
    "Pernambuco": "PE",
    "Piauí": "PI",
    "Rio de Janeiro": "RJ",
    "Rio Grande do Norte": "RN",
    "Rio Grande do Sul": "RS",
    "Rondônia": "RO",
    "Roraima": "RR",
    "Santa Catarina": "SC",
    "São Paulo": "SP",
    "Sergipe": "SE",
    "Tocantins": "TO",
}


class SpaniSpider(scrapy.Spider):
    name = "spani"
    allowed_domains: ClassVar[list[str]] = ["lojas.spani.com.br"]
    start_urls: ClassVar[list[str]] = [
        "https://lojas.spani.com.br/page-data/lojas/page-data.json"
    ]

    def parse(self, response):
        payload = json.loads(response.body)
        stores = payload["result"]["data"]["lojas"]["edges"]
        for store in stores:
            node = store["node"]
            detail_url = (
                f"https://lojas.spani.com.br/page-data/lojas/{node['slug']}/page-data.json"
            )
            yield response.follow(
                detail_url,
                callback=self.parse_detail_page,
                cb_kwargs={"store_node": node},
            )

    def parse_detail_page(self, response, store_node):
        payload = json.loads(response.body)
        data = payload["result"]["data"]
        store_data = data["contentfulLojas"]
        tabloides = data["allContentfulTabloide"]["edges"]

        store = self._build_store_item(store_data, store_node).load_item()

        for tabloide in tabloides:
            node = tabloide["node"]
            tabloid_item = ItemLoader(item=TabloidItem())
            tabloid_item.add_value("start_date", node.get("dataInicio"))
            tabloid_item.add_value("end_date", node.get("dataFim"))
            tabloid_item.add_value(
                "title", (node.get("tabloideRef") or {}).get("nomeTabloide")
            )

            pages = []
            cover_url = self._extract_cover_url(node)
            if cover_url:
                pages.append(
                    {
                        "order": len(pages),
                        "kind": PAGE_KIND_IMAGE,
                        "url": response.urljoin(cover_url),
                    }
                )

            pdf_url = self._extract_pdf_url(node)
            if pdf_url:
                pages.append(
                    {
                        "order": len(pages),
                        "kind": PAGE_KIND_PDF,
                        "url": response.urljoin(pdf_url),
                    }
                )
            if pages:
                tabloid_item.add_value("pages", pages)

            tabloid_item.add_value("store", store)
            yield tabloid_item.load_item()

    def _build_store_item(self, store_data, store_node):
        store_item = ItemLoader(item=StoreItem())
        store_item.add_value("name", self._clean(store_data.get("nome")))
        code = store_data.get("numero")
        store_item.add_value("code", str(code) if code is not None else None)
        store_item.add_value("slug", self._clean(store_data.get("slug")))
        store_item.add_value("telephone_1", self._clean(store_data.get("telefone")))
        store_item.add_value(
            "whatsapp",
            self._first_present(
                store_node.get("shortLink"), store_node.get("whatsApp")
            ),
        )
        store_item.add_value(
            "hours_week",
            self._format_hours(
                store_data.get("diaUtilAbre"), store_data.get("diaUtilFecha")
            ),
        )
        store_item.add_value(
            "hours_sunday",
            self._format_hours(
                store_data.get("domingoAbre"), store_data.get("domingoFecha")
            ),
        )
        store_item.add_value(
            "hours_holiday",
            self._format_hours(
                store_data.get("feriadoAbre"), store_data.get("feriadoFecha")
            ),
        )

        address_item = ItemLoader(item=AddressItem())
        address_item.add_value("city", self._clean(store_data.get("municipio")))
        address_item.add_value(
            "state", self._normalize_state(store_data.get("estado"))
        )
        address_item.add_value(
            "address_line_1", self._clean(store_data.get("logradouro"))
        )
        address_item.add_value("district", self._clean(store_data.get("bairro")))
        address_item.add_value("zip_code", self._clean(store_data.get("cep")))
        address_item.add_value("latitude", store_data.get("lat"))
        address_item.add_value("longitude", store_data.get("lng"))
        store_item.add_value("address", address_item.load_item())
        return store_item

    @staticmethod
    def _extract_cover_url(node):
        capa = node.get("capa") or {}
        local_file = capa.get("localFile") or {}
        image_sharp = local_file.get("childImageSharp") or {}
        gatsby_data = image_sharp.get("gatsbyImageData") or {}
        images = gatsby_data.get("images") or {}
        fallback = images.get("fallback") or {}
        return fallback.get("src")

    @staticmethod
    def _extract_pdf_url(node):
        pdf = node.get("pdf") or {}
        file_data = pdf.get("file") or {}
        return file_data.get("url")

    @staticmethod
    def _format_hours(opening, closing):
        if opening and closing:
            return f"{opening} - {closing}"
        return opening or closing

    @staticmethod
    def _first_present(*values):
        for value in values:
            if isinstance(value, str):
                value = value.strip()
            if value:
                return value
        return None

    @staticmethod
    def _clean(value):
        if isinstance(value, str):
            return value.strip()
        return value

    @staticmethod
    def _normalize_state(state):
        if not state:
            return None
        state = state.strip()
        return STATE_ABBREVIATIONS.get(state, state)
