"""Generic Prefect flow that runs any tabloid Scrapy spider."""

from __future__ import annotations

from prefect import flow

from flows._common import crawl_and_publish, validate_spider_name


@flow(name="tabloid-crawl", flow_run_name="crawl-{spider}", log_prints=True)
def crawl(
    spider: str,
    s3_prefix: str | None = None,
    load_to_supabase: bool = True,
) -> dict[str, object]:
    """Crawl a spider's flyers into a JSON Lines feed, upload it to S3, load it into Supabase, and publish artifacts."""
    spider = validate_spider_name(spider)
    return crawl_and_publish(
        spider_name=spider,
        s3_prefix=s3_prefix or spider,
        load_to_supabase=load_to_supabase,
    )
