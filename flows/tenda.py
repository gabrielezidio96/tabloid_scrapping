"""Prefect flow that runs the Tenda Atacado Scrapy spider."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from prefect import flow, get_run_logger
from prefect.runtime import flow_run

DATA_DIRECTORY = Path(os.environ.get("TABLOID_DATA_DIR", "/opt/tabloid/data"))
PROJECT_ROOT = Path(__file__).resolve().parents[1]


@flow(name="tenda-crawl", log_prints=True)
def tenda_crawl() -> dict[str, object]:
    """Crawl Tenda flyers into a JSON Lines feed and report the item count."""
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
    return {"items": item_count, "path": str(output_path)}
