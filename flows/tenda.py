"""Prefect flow that runs the Tenda Atacado Scrapy spider."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

from prefect import flow, get_run_logger, task
from prefect.artifacts import create_markdown_artifact, create_table_artifact
from prefect.runtime import flow_run
from prefect_aws.s3 import S3Bucket

DATA_DIRECTORY = Path(os.environ.get("TABLOID_DATA_DIR", "/opt/tabloid/data"))
PROJECT_ROOT = Path(__file__).resolve().parents[1]
S3_BLOCK_NAME = os.environ.get("TABLOID_S3_BLOCK", "tabloid-s3-bucket")
S3_PREFIX = os.environ.get("TABLOID_S3_PREFIX", "tenda")
PREVIEW_ITEM_LIMIT = 20


def _load_preview(path: Path, limit: int = PREVIEW_ITEM_LIMIT) -> list[dict[str, object]]:
    """Read the first ``limit`` JSON Lines items into flat table rows."""
    rows: list[dict[str, object]] = []
    if not path.exists():
        return rows

    with path.open(encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            item = json.loads(line)
            store = item.get("store") or {}
            address = store.get("address") or {}
            rows.append(
                {
                    "start_date": item.get("start_date"),
                    "end_date": item.get("end_date"),
                    "store": store.get("name"),
                    "city": address.get("city"),
                    "state": address.get("state"),
                    "pages": len(item.get("image_urls") or []),
                }
            )
            if len(rows) >= limit:
                break
    return rows


@task
def upload_feed_to_s3(path: Path, key: str) -> str:
    """Upload the JSON Lines feed and return its ``s3://`` URI."""
    logger = get_run_logger()
    s3_bucket = S3Bucket.load(S3_BLOCK_NAME)
    uploaded_key = s3_bucket.upload_from_path(path, key)
    s3_uri = f"s3://{s3_bucket.bucket_name}/{uploaded_key}"
    logger.info("Uploaded %s to %s", path, s3_uri)
    return s3_uri


@flow(name="tenda-crawl", log_prints=True)
def tenda_crawl() -> dict[str, object]:
    """Crawl Tenda flyers into a JSON Lines feed, upload it to S3, and publish artifacts."""
    logger = get_run_logger()

    output_directory = DATA_DIRECTORY / "tenda"
    output_directory.mkdir(parents=True, exist_ok=True)
    output_path = output_directory / f"{flow_run.id}.jsonl"

    command = [
        sys.executable,
        "-m",
        "scrapy",
        "crawl",
        "tenda",
        "-s",
        "FEED_EXPORT_ENCODING=utf-8",
        "-O",
        str(output_path),
    ]
    # The Scrapy package uses a src/ layout and is not pip-installed in the
    # worker, so expose it to the subprocess explicitly.
    environment = os.environ.copy()
    source_directory = str(PROJECT_ROOT / "src")
    environment["PYTHONPATH"] = os.pathsep.join(
        [source_directory, environment.get("PYTHONPATH", "")]
    ).rstrip(os.pathsep)

    logger.info("Running: %s", " ".join(command))
    result = subprocess.run(command, cwd=PROJECT_ROOT, env=environment, check=False)
    if result.returncode != 0:
        raise RuntimeError(f"The tenda spider exited with code {result.returncode}.")

    item_count = sum(1 for _ in output_path.open(encoding="utf-8")) if output_path.exists() else 0
    logger.info("Scraped %s items into %s", item_count, output_path)

    s3_uri = upload_feed_to_s3(output_path, f"{S3_PREFIX}/{flow_run.id}.jsonl")

    preview_rows = _load_preview(output_path)
    if preview_rows:
        create_table_artifact(
            table=preview_rows,
            key="tenda-extraction-preview",
            description=f"First {len(preview_rows)} of {item_count} extracted Tenda items.",
        )

    create_markdown_artifact(
        markdown=(
            "# Tenda extraction\n\n"
            f"- **Flow run:** `{flow_run.id}`\n"
            f"- **Items extracted:** {item_count}\n"
            f"- **Local feed:** `{output_path}`\n"
            f"- **S3 object:** `{s3_uri}`\n"
            f"- **Preview rows:** {len(preview_rows)} of {item_count}\n"
        ),
        key="tenda-extraction-summary",
        description="Summary of the Tenda crawl and where the full feed was stored.",
    )

    return {"items": item_count, "path": str(output_path), "s3_uri": s3_uri}
