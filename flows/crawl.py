"""Generic Prefect flow that runs any tabloid Scrapy spider."""

from __future__ import annotations

import re

from prefect import flow

from flows._common import crawl_and_publish

SPIDER_NAME_PATTERN = re.compile(r"^[a-z][a-z0-9_]*$")


@flow(name="tabloid-crawl", flow_run_name="crawl-{spider}", log_prints=True)
def crawl(spider: str, s3_prefix: str | None = None) -> dict[str, object]:
    """Crawl a spider's flyers into a JSON Lines feed, upload it to S3, and publish artifacts."""
    if not isinstance(spider, str) or not SPIDER_NAME_PATTERN.fullmatch(spider):
        raise ValueError(f"Invalid spider name: {spider!r}")
    return crawl_and_publish(
        spider_name=spider,
        s3_prefix=s3_prefix or spider,
    )
