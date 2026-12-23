"""Shared transform + Supabase load steps used by crawl and load flows."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from prefect import get_run_logger, task
from prefect.artifacts import create_markdown_artifact

from flows._supabase import upsert_transformed
from flows._transform import TransformResult, transform_feed


def build_load_markdown(
    spider: str, result: TransformResult, summary: dict[str, Any]
) -> str:
    display_name = spider.capitalize()
    lines = [
        f"# {display_name} Supabase load",
        "",
        f"- **Feed:** `{summary['feed_key']}`",
        f"- **Items read:** {summary['items_read']}",
        f"- **Items skipped:** {summary['items_skipped']}",
        f"- **States upserted:** {summary['states_upserted']}",
        f"- **Cities upserted:** {summary['cities_upserted']}",
        f"- **Stores upserted:** {summary['stores_upserted']}",
        f"- **Store locations upserted:** {summary['store_locations_upserted']}",
        f"- **Flyers upserted:** {summary['flyers_upserted']}",
        f"- **Flyer/store links upserted:** {summary['flyer_stores_upserted']}",
    ]
    if result.skipped:
        lines.extend(["", "## Skipped items", ""])
        for skipped in result.skipped[:10]:
            lines.append(f"- Line {skipped.line}: {', '.join(skipped.reasons)}")
        remaining = len(result.skipped) - 10
        if remaining > 0:
            lines.append(f"- ... and {remaining} more")
    return "\n".join(lines) + "\n"


@task
def transform_feed_task(path: str, spider: str, feed_key: str) -> TransformResult:
    logger = get_run_logger()
    result = transform_feed(Path(path), source=spider, feed_key=feed_key)
    logger.info(
        "Transformed %s %s items: %s states, %s cities, %s stores, "
        "%s store locations, %s flyers, %s links, %s skipped",
        result.items_read,
        spider,
        len(result.states),
        len(result.cities),
        len(result.stores),
        len(result.store_locations),
        len(result.flyers),
        len(result.flyer_stores),
        result.items_skipped,
    )
    for skipped in result.skipped[:10]:
        logger.warning("Skipped line %s: %s", skipped.line, ", ".join(skipped.reasons))
    return result


@task(retries=2, retry_delay_seconds=15)
def upsert_feed_task(result: TransformResult) -> dict[str, int]:
    logger = get_run_logger()
    counts = upsert_transformed(result)
    logger.info(
        "Upserted into Supabase: %s states, %s cities, %s stores, "
        "%s store locations, %s flyers, %s links",
        counts["states_upserted"],
        counts["cities_upserted"],
        counts["stores_upserted"],
        counts["store_locations_upserted"],
        counts["flyers_upserted"],
        counts["flyer_stores_upserted"],
    )
    return counts


def ingest_feed(path: Path, *, spider: str, feed_key: str) -> dict[str, Any]:
    """Transform a JSONL feed and upsert it into Supabase, publishing a summary."""
    result = transform_feed_task(path=str(path), spider=spider, feed_key=feed_key)
    counts = upsert_feed_task(result)
    summary: dict[str, Any] = {
        "feed_key": feed_key,
        "items_read": result.items_read,
        "items_skipped": result.items_skipped,
        **counts,
    }
    create_markdown_artifact(
        markdown=build_load_markdown(spider, result, summary),
        key=f"{spider}-load-summary",
        description=(
            f"Transform of {feed_key} and Supabase upsert counts for {spider}."
        ),
    )
    return summary
