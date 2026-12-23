"""Prefect flow that transforms an S3 feed and upserts it into Supabase."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from prefect import flow, get_run_logger, task
from prefect_aws.s3 import S3Bucket

from flows._common import (
    DATA_DIRECTORY,
    S3_BLOCK_NAME,
    validate_spider_name,
)
from flows._ingest import ingest_feed


def _bucket_folder(s3_bucket: Any) -> str:
    return str(getattr(s3_bucket, "bucket_folder", "") or "").strip("/")


def strip_bucket_folder(s3_bucket: Any, key: str) -> str:
    """Return a key relative to the block's bucket folder."""
    folder = _bucket_folder(s3_bucket)
    normalized = key.lstrip("/")
    if folder and normalized.startswith(folder + "/"):
        return normalized[len(folder) + 1 :]
    return normalized


def join_bucket_folder(s3_bucket: Any, key: str) -> str:
    """Return the full S3 object key including the block's bucket folder."""
    folder = _bucket_folder(s3_bucket)
    normalized = key.lstrip("/")
    if folder and normalized != folder and not normalized.startswith(folder + "/"):
        return f"{folder}/{normalized}"
    return normalized


def _modified_sort_key(obj: dict[str, Any]) -> float:
    value = obj.get("LastModified")
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=UTC)
        return value.timestamp()
    if isinstance(value, str) and value:
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError:
            return 0.0
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=UTC)
        return parsed.timestamp()
    return 0.0


def _is_empty_object(obj: dict[str, Any]) -> bool:
    size = obj.get("Size")
    if size is None:
        return False
    try:
        return int(size) <= 0
    except (TypeError, ValueError):
        return False


@task
def find_latest_feed(spider: str, s3_prefix: str | None = None) -> str:
    """Find the most recently modified JSONL feed under the spider's S3 prefix."""
    logger = get_run_logger()
    s3_bucket = S3Bucket.load(S3_BLOCK_NAME)
    prefix = (s3_prefix or spider).strip("/") or spider
    objects = s3_bucket.list_objects(folder=f"{prefix}/")

    candidates: list[dict[str, Any]] = []
    for obj in objects:
        key = str(obj.get("Key") or "")
        relative_key = strip_bucket_folder(s3_bucket, key)
        if not relative_key.startswith(prefix + "/"):
            continue
        name = relative_key[len(prefix) + 1 :]
        if not name or "/" in name or not name.endswith(".jsonl"):
            continue
        if _is_empty_object(obj):
            continue
        candidates.append(obj)

    if not candidates:
        raise FileNotFoundError(
            f"No non-empty .jsonl feeds found under s3 prefix {prefix!r} "
            f"in block {S3_BLOCK_NAME!r}."
        )

    latest = max(candidates, key=_modified_sort_key)
    latest_key = str(latest["Key"])
    logger.info("Latest feed under %s: %s", prefix, latest_key)
    return latest_key


@task
def download_feed(feed_key: str, spider: str) -> dict[str, str]:
    """Download a feed from S3 into TABLOID_DATA_DIR/<spider>/."""
    logger = get_run_logger()
    s3_bucket = S3Bucket.load(S3_BLOCK_NAME)
    relative_key = strip_bucket_folder(s3_bucket, feed_key)
    canonical_key = join_bucket_folder(s3_bucket, relative_key)
    if not relative_key or relative_key.endswith("/"):
        raise ValueError(f"Invalid feed key: {feed_key!r}")

    target_directory = DATA_DIRECTORY / spider
    target_directory.mkdir(parents=True, exist_ok=True)
    local_path = target_directory / Path(relative_key).name
    downloaded_path = s3_bucket.download_object_to_path(relative_key, local_path)
    logger.info("Downloaded %s to %s", canonical_key, downloaded_path)
    return {"path": str(downloaded_path), "feed_key": canonical_key}


@flow(name="tabloid-load", flow_run_name="load-{spider}", log_prints=True)
def load(
    spider: str,
    feed_key: str | None = None,
    s3_prefix: str | None = None,
) -> dict[str, object]:
    """Transform an existing S3 feed for a spider and upsert it into Supabase.

    Without ``feed_key`` the newest ``.jsonl`` object under the spider's S3 prefix
    is loaded. Pass an explicit key to backfill or retry a specific feed.
    """
    spider = validate_spider_name(spider)
    key = feed_key or find_latest_feed(spider=spider, s3_prefix=s3_prefix)
    downloaded = download_feed(feed_key=key, spider=spider)
    return ingest_feed(
        Path(downloaded["path"]),
        spider=spider,
        feed_key=downloaded["feed_key"],
    )
