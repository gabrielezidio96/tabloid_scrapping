from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace

from flows.load import (
    _is_empty_object,
    _modified_sort_key,
    join_bucket_folder,
    strip_bucket_folder,
)


def test_bucket_folder_helpers_round_trip():
    bucket = SimpleNamespace(bucket_folder="feeds")
    assert strip_bucket_folder(bucket, "feeds/tenda/run-1.jsonl") == "tenda/run-1.jsonl"
    assert join_bucket_folder(bucket, "tenda/run-1.jsonl") == "feeds/tenda/run-1.jsonl"
    assert join_bucket_folder(bucket, "feeds/tenda/run-1.jsonl") == "feeds/tenda/run-1.jsonl"
    assert strip_bucket_folder(bucket, "tenda/run-1.jsonl") == "tenda/run-1.jsonl"


def test_bucket_folder_helpers_without_folder():
    bucket = SimpleNamespace(bucket_folder="")
    assert strip_bucket_folder(bucket, "tenda/run-1.jsonl") == "tenda/run-1.jsonl"
    assert join_bucket_folder(bucket, "tenda/run-1.jsonl") == "tenda/run-1.jsonl"


def test_modified_sort_key_orders_datetimes():
    older = {"LastModified": datetime(2026, 12, 23, 7, 0, tzinfo=UTC)}
    newer = {"LastModified": datetime(2026, 12, 23, 7, 30, tzinfo=UTC)}
    assert _modified_sort_key(newer) > _modified_sort_key(older)
    assert _modified_sort_key({}) == 0.0
    assert _modified_sort_key({"LastModified": "2026-12-23T07:30:00Z"}) > _modified_sort_key(
        {"LastModified": "2026-12-23T07:00:00Z"}
    )


def test_is_empty_object_skips_zero_byte_feeds():
    assert _is_empty_object({"Size": 0}) is True
    assert _is_empty_object({"Size": "0"}) is True
    assert _is_empty_object({"Size": 42}) is False
    assert _is_empty_object({}) is False
