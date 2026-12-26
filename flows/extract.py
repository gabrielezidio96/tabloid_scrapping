"""Prefect flow that turns flyer pages into AI-extracted product posts and prices."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import httpx
from prefect import flow, get_run_logger
from prefect.artifacts import create_markdown_artifact, create_table_artifact

from flows._ai import create_ollama_client, resolve_model
from flows._common import validate_spider_name
from flows._extract_engine import build_preview_rows, run_extraction
from flows._extraction import ModelPageExtractor
from flows._extraction_store import SupabaseExtractionStore
from flows._media import FlyerMediaLoader
from flows._supabase import create_supabase_rest_client
from flows._transform import read_feed
from flows.load import download_feed, find_latest_feed

SAO_PAULO = ZoneInfo("America/Sao_Paulo")


def build_extraction_markdown(summary: dict[str, Any]) -> str:
    lines = [
        f"# {str(summary['source']).capitalize()} AI extraction",
        "",
        f"- **Feed:** `{summary['feed_key']}`",
        f"- **Model:** `{summary['model']}` (`{summary['provider']}`)",
        f"- **Extractor version:** `{summary['extractor_version']}`",
        f"- **Unique flyer candidates:** {summary['candidates']}",
        f"- **Flyers selected:** {summary['flyers_selected']}",
        f"- **Flyers applied:** {summary['flyers_applied']}",
        f"- **Already current (skipped):** {summary['flyers_already_current']}",
        f"- **Flyers failed:** {summary['flyers_failed']}",
        f"- **Unique pages:** {summary['pages_unique']}",
        f"- **Page cache hits:** {summary['pages_cache_hits']}",
        f"- **Pages extracted by AI:** {summary['pages_extracted']}",
        f"- **Pages failed:** {summary['pages_failed']}",
        f"- **Cache write failures:** {summary.get('cache_write_failures', 0)}",
        f"- **Posts saved:** {summary['posts_saved']}",
        f"- **Prices saved:** {summary['prices_saved']}",
        f"- **Extraction warnings:** {summary['warnings_count']}",
    ]

    skipped = summary.get("skipped") or []
    if skipped:
        lines.extend(["", "## Skipped flyers", ""])
        for item in skipped[:15]:
            lines.append(f"- `{item['flyer_key']}`: {', '.join(item['reasons'])}")
        if len(skipped) > 15:
            lines.append(f"- ... and {len(skipped) - 15} more")

    failures = summary.get("failures") or []
    if failures:
        lines.extend(["", "## Failures", ""])
        for failure in failures[:15]:
            target = failure.get("flyer_key") or failure.get("page_hash", "")
            page = f" page {failure['page_number']}" if "page_number" in failure else ""
            lines.append(
                f"- `{target}`{page} ({failure['stage']}): {failure['error']}"
            )
        if len(failures) > 15:
            lines.append(f"- ... and {len(failures) - 15} more")

    warnings = summary.get("warnings") or []
    if warnings:
        lines.extend(["", "## Extraction warnings", ""])
        for warning in warnings[:10]:
            lines.append(f"- {warning}")
        remaining = summary["warnings_count"] - min(len(warnings), 10)
        if remaining > 0:
            lines.append(f"- ... and {remaining} more")
    return "\n".join(lines) + "\n"


@flow(name="tabloid-extract", flow_run_name="extract-{spider}", log_prints=True)
def extract(
    spider: str,
    feed_key: str | None = None,
    s3_prefix: str | None = None,
    model: str | None = None,
    force: bool = False,
    include_expired: bool = False,
    limit: int | None = None,
) -> dict[str, object]:
    """Extract unique flyer pages from a feed into Supabase posts and prices.

    Without ``feed_key`` the newest feed under the spider's S3 prefix is used.
    Flyers already current for the same content and extractor version are left
    untouched, and identical pages are sent to the model only once.
    """
    spider = validate_spider_name(spider)
    logger = get_run_logger()
    key = feed_key or find_latest_feed(spider=spider, s3_prefix=s3_prefix)
    downloaded = download_feed(feed_key=key, spider=spider)
    feed_path = Path(downloaded["path"])
    items = read_feed(feed_path)
    resolved_model = resolve_model(model)
    logger.info(
        "Extracting %s flyer pages from %s with model %s",
        len(items),
        downloaded["feed_key"],
        resolved_model,
    )

    today = datetime.now(SAO_PAULO).date()
    with (
        httpx.Client(
            timeout=httpx.Timeout(60.0, connect=15.0),
            follow_redirects=True,
            headers={"User-Agent": "tabloid-scrapping/0.1"},
        ) as media_client,
        create_supabase_rest_client() as supabase_client,
        create_ollama_client() as ai_client,
    ):
        extractor = ModelPageExtractor(ai_client, model=resolved_model)
        summary = run_extraction(
            items,
            source=spider,
            feed_key=downloaded["feed_key"],
            store=SupabaseExtractionStore(supabase_client),
            media_loader=FlyerMediaLoader(media_client),
            extractor=extractor,
            today=today,
            force=force,
            include_expired=include_expired,
            limit=limit,
            log=logger.info,
        )

    preview_rows = build_preview_rows(
        spider, downloaded["feed_key"], summary.get("preview_posts", [])
    )
    if preview_rows:
        create_table_artifact(
            table=preview_rows,
            key=f"{spider}-ai-extraction-preview",
            description=(
                f"First {len(preview_rows)} extracted offers for {spider} using "
                f"{resolved_model}."
            ),
        )
    create_markdown_artifact(
        markdown=build_extraction_markdown(summary),
        key=f"{spider}-ai-extraction-summary",
        description=(
            f"AI extraction summary for {spider}: {summary['flyers_applied']} flyers, "
            f"{summary['posts_saved']} posts, {summary['prices_saved']} prices."
        ),
    )
    logger.info(
        "AI extraction finished: %s flyers applied, %s already current, %s failed; "
        "%s pages sent, %s cache hits; %s posts, %s prices",
        summary["flyers_applied"],
        summary["flyers_already_current"],
        summary["flyers_failed"],
        summary["pages_extracted"],
        summary["pages_cache_hits"],
        summary["posts_saved"],
        summary["prices_saved"],
    )
    return summary
