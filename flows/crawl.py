"""Generic Prefect flow that runs any tabloid Scrapy spider."""

from __future__ import annotations

from prefect import flow

from flows._common import crawl_and_publish


@flow(name="tabloid-crawl", log_prints=True)
def crawl(spider: str, s3_prefix: str | None = None) -> dict[str, object]:
    """Crawl a spider's flyers into a JSON Lines feed, upload it to S3, and publish artifacts."""
    return crawl_and_publish(
        spider_name=spider,
        s3_prefix=s3_prefix or spider,
    )
