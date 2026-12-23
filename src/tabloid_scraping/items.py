import scrapy
from itemloaders.processors import TakeFirst

PAGE_KIND_IMAGE = "image"
PAGE_KIND_PDF = "pdf"


class TabloidItem(scrapy.Item):
    """A flyer, whose pages are ordered images and/or PDFs.

    ``pages`` is a list of ``{"order": int, "kind": "image" | "pdf", "url": str}``.
    """

    start_date = scrapy.Field(output_processor=TakeFirst())
    end_date = scrapy.Field(output_processor=TakeFirst())
    external_id = scrapy.Field(output_processor=TakeFirst())
    title = scrapy.Field(output_processor=TakeFirst())
    pages = scrapy.Field()
    store = scrapy.Field(output_processor=TakeFirst())


class AddressItem(scrapy.Item):
    city = scrapy.Field(output_processor=TakeFirst())
    state = scrapy.Field(output_processor=TakeFirst())
    address_line_1 = scrapy.Field(output_processor=TakeFirst())
    address_line_2 = scrapy.Field(output_processor=TakeFirst())
    number = scrapy.Field(output_processor=TakeFirst())
    district = scrapy.Field(output_processor=TakeFirst())
    zip_code = scrapy.Field(output_processor=TakeFirst())
    latitude = scrapy.Field(output_processor=TakeFirst())
    longitude = scrapy.Field(output_processor=TakeFirst())


class StoreItem(scrapy.Item):
    name = scrapy.Field(output_processor=TakeFirst())
    code = scrapy.Field(output_processor=TakeFirst())
    slug = scrapy.Field(output_processor=TakeFirst())
    email = scrapy.Field(output_processor=TakeFirst())
    telephone_1 = scrapy.Field(output_processor=TakeFirst())
    telephone_2 = scrapy.Field(output_processor=TakeFirst())
    whatsapp = scrapy.Field(output_processor=TakeFirst())
    hours_week = scrapy.Field(output_processor=TakeFirst())
    hours_sunday = scrapy.Field(output_processor=TakeFirst())
    hours_saturday = scrapy.Field(output_processor=TakeFirst())
    hours_holiday = scrapy.Field(output_processor=TakeFirst())
    is_closed = scrapy.Field(output_processor=TakeFirst())
    has_delivery = scrapy.Field(output_processor=TakeFirst())
    has_pickup = scrapy.Field(output_processor=TakeFirst())
    address = scrapy.Field(output_processor=TakeFirst())
