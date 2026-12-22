"""Prefect flow that runs the Tenda Atacado Scrapy spider."""

from __future__ import annotations

import os

from prefect import flow

from flows._common import crawl_and_publish

S3_PREFIX = os.environ.get("TABLOID_S3_PREFIX", "tenda")


def _preview_row(item: dict[str, object]) -> dict[str, object]:
    store = item.get("store") or {}
    address = store.get("address") or {}
    return {
        "start_date": item.get("start_date"),
        "end_date": item.get("end_date"),
        "store": store.get("name"),
        "city": address.get("city"),
        "state": address.get("state"),
        "pages": len(item.get("image_urls") or []),
    }


@flow(name="tenda-crawl", log_prints=True)
def tenda_crawl() -> dict[str, object]:
    """Crawl Tenda flyers into a JSON Lines feed, upload it to S3, and publish artifacts."""
    return crawl_and_publish(
        spider_name="tenda",
        display_name="Tenda",
        s3_prefix=S3_PREFIX,
        preview_row_builder=_preview_row,
    )
