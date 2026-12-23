"""Tenda Atacado flyer spider migrated from tabloid-scrapping-old."""

import json
from typing import ClassVar

import scrapy
from scrapy.loader import ItemLoader

from tabloid_scraping.items import (
    PAGE_KIND_IMAGE,
    AddressItem,
    StoreItem,
    TabloidItem,
)


class TendaSpider(scrapy.Spider):
    name = "tenda"
    allowed_domains: ClassVar[list[str]] = ["tendaatacado.com.br"]
    start_urls: ClassVar[list[str]] = [
        "https://api.tendaatacado.com.br/api/public/branch/flyers?per_page=12"
    ]

    def parse(self, response):
        payload = json.loads(response.body)
        for data in payload["data"]:
            tabloid_item = ItemLoader(item=TabloidItem())
            tabloid_item.add_value("external_id", str(data["id"]))
            tabloid_item.add_value("title", data.get("name"))
            tabloid_item.add_value("start_date", data["startDate"])
            tabloid_item.add_value("end_date", data["endDate"])
            tabloid_item.add_value(
                "pages",
                [
                    {
                        "order": page["order"],
                        "kind": PAGE_KIND_IMAGE,
                        "url": page["image"],
                    }
                    for page in data["pages"]
                ],
            )

            branch = data["branch"]
            store_item = ItemLoader(item=StoreItem())
            store_item.add_value("name", branch["name"])
            store_item.add_value("code", branch["code"])
            store_item.add_value("email", branch["email"])
            store_item.add_value("whatsapp", branch["numberWhatsApp"])
            store_item.add_value("telephone_1", branch["phone"])
            store_item.add_value("telephone_2", branch["phone2"])
            store_item.add_value("hours_week", branch["hoursWeek"])
            store_item.add_value("hours_sunday", branch["hoursSunday"])
            store_item.add_value("hours_saturday", branch["hoursSaturday"])
            store_item.add_value("hours_holiday", branch["hoursHoliday"])
            store_item.add_value("is_closed", branch["storeClosed"])
            store_item.add_value("has_delivery", branch["hasDelivery"])
            store_item.add_value("has_pickup", branch["hasPickup"])

            address = branch["address"]
            address_item = ItemLoader(item=AddressItem())
            for field, key in {
                "city": "city",
                "state": "state",
                "address_line_1": "addressLine1",
                "address_line_2": "addressLine2",
                "number": "number",
                "district": "district",
                "zip_code": "zipCode",
                "latitude": "latitude",
                "longitude": "longitude",
            }.items():
                address_item.add_value(field, address[key])

            store_item.add_value("address", address_item.load_item())
            tabloid_item.add_value("store", store_item.load_item())
            yield tabloid_item.load_item()
