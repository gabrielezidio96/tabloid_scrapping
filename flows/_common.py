"""Shared helpers for the tabloid Scrapy Prefect flows."""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

from prefect import get_run_logger, task
from prefect.artifacts import create_markdown_artifact, create_table_artifact
from prefect.runtime import flow_run
from prefect_aws.s3 import S3Bucket

from flows._ingest import ingest_feed

DATA_DIRECTORY = Path(os.environ.get("TABLOID_DATA_DIR", "/opt/tabloid/data"))
PROJECT_ROOT = Path(__file__).resolve().parents[1]
S3_BLOCK_NAME = os.environ.get("TABLOID_S3_BLOCK", "tabloid-s3-bucket")
PREVIEW_ITEM_LIMIT = 20
SPIDER_NAME_PATTERN = re.compile(r"^[a-z][a-z0-9_]*$")


def validate_spider_name(spider: str) -> str:
    if not isinstance(spider, str) or not SPIDER_NAME_PATTERN.fullmatch(spider):
        raise ValueError(f"Invalid spider name: {spider!r}")
    return spider


def preview_row(item: dict[str, Any]) -> dict[str, object]:
    """Flatten a generic tabloid item into a preview table row."""
    store = item.get("store") or {}
    address = store.get("address") or {}
    pages = item.get("pages") or []
    kind_counts: dict[str, int] = {}
    for page in pages:
        kind = str(page.get("kind") or "unknown")
        kind_counts[kind] = kind_counts.get(kind, 0) + 1
    media = " + ".join(
        f"{count} {kind}{'' if count == 1 else 's'}"
        for kind, count in kind_counts.items()
    )
    return {
        "start_date": item.get("start_date"),
        "end_date": item.get("end_date"),
        "title": item.get("title"),
        "store": store.get("name"),
        "city": address.get("city"),
        "state": address.get("state"),
        "pages": len(pages),
        "media": media or None,
    }


def load_preview(path: Path, limit: int = PREVIEW_ITEM_LIMIT) -> list[dict[str, object]]:
    """Read the first ``limit`` JSON Lines items into flat table rows."""
    rows: list[dict[str, object]] = []
    if not path.exists():
        return rows

    with path.open(encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            rows.append(preview_row(json.loads(line)))
            if len(rows) >= limit:
                break
    return rows


@task
def upload_feed_to_s3(path: Path, key: str) -> tuple[str, str]:
    """Upload the JSON Lines feed and return its ``s3://`` URI and S3 key."""
    logger = get_run_logger()
    s3_bucket = S3Bucket.load(S3_BLOCK_NAME)
    uploaded_key = s3_bucket.upload_from_path(path, key)
    s3_uri = f"s3://{s3_bucket.bucket_name}/{uploaded_key}"
    logger.info("Uploaded %s to %s", path, s3_uri)
    return s3_uri, uploaded_key


def crawl_and_publish(
    *,
    spider_name: str,
    s3_prefix: str,
    load_to_supabase: bool = True,
) -> dict[str, object]:
    """Run a spider, upload its feed to S3, load it into Supabase, and publish artifacts."""
    logger = get_run_logger()
    display_name = spider_name.capitalize()

    output_directory = DATA_DIRECTORY / spider_name
    output_directory.mkdir(parents=True, exist_ok=True)
    output_path = output_directory / f"{flow_run.id}.jsonl"

    command = [
        sys.executable,
        "-m",
        "scrapy",
        "crawl",
        spider_name,
        "-s",
        "FEED_EXPORT_ENCODING=utf-8",
        "-O",
        str(output_path),
    ]
    # The Scrapy package uses a src/ layout and is not installed as a package,
    # so expose it to the subprocess explicitly.
    environment = os.environ.copy()
    source_directory = str(PROJECT_ROOT / "src")
    environment["PYTHONPATH"] = os.pathsep.join(
        [source_directory, environment.get("PYTHONPATH", "")]
    ).rstrip(os.pathsep)

    logger.info("Running: %s", " ".join(command))
    result = subprocess.run(command, cwd=PROJECT_ROOT, env=environment, check=False)
    if result.returncode != 0:
        raise RuntimeError(f"The {spider_name} spider exited with code {result.returncode}.")

    item_count = sum(1 for _ in output_path.open(encoding="utf-8")) if output_path.exists() else 0
    logger.info("Scraped %s items into %s", item_count, output_path)

    s3_uri, uploaded_key = upload_feed_to_s3(output_path, f"{s3_prefix}/{flow_run.id}.jsonl")

    load_summary: dict[str, Any] | None = None
    if load_to_supabase:
        load_summary = ingest_feed(output_path, spider=spider_name, feed_key=uploaded_key)

    preview_rows = load_preview(output_path)
    if preview_rows:
        create_table_artifact(
            table=preview_rows,
            key=f"{spider_name}-extraction-preview",
            description=f"First {len(preview_rows)} of {item_count} extracted {display_name} items.",
        )

    if load_summary is None:
        load_line = "- **Supabase load:** skipped\n"
    else:
        load_line = (
            f"- **Supabase load:** {load_summary['states_upserted']} states, "
            f"{load_summary['cities_upserted']} cities, "
            f"{load_summary['stores_upserted']} stores, "
            f"{load_summary['store_locations_upserted']} store locations, "
            f"{load_summary['flyers_upserted']} flyers, "
            f"{load_summary['flyer_stores_upserted']} flyer/store links upserted "
            f"({load_summary['items_skipped']} items skipped)\n"
        )

    create_markdown_artifact(
        markdown=(
            f"# {display_name} extraction\n\n"
            f"- **Flow run:** `{flow_run.id}`\n"
            f"- **Items extracted:** {item_count}\n"
            f"- **Local feed:** `{output_path}`\n"
            f"- **S3 object:** `{s3_uri}`\n"
            f"{load_line}"
            f"- **Preview rows:** {len(preview_rows)} of {item_count}\n"
        ),
        key=f"{spider_name}-extraction-summary",
        description=f"Summary of the {display_name} crawl and where the full feed was stored.",
    )

    return {
        "items": item_count,
        "path": str(output_path),
        "s3_uri": s3_uri,
        "load": load_summary,
    }
